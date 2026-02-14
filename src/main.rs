use tokio::net::TcpStream;
use tokio::io::{AsyncWriteExt, BufReader, AsyncBufReadExt};
use serde_json::json;
use anyhow::Result;
use std::ptr;
use std::thread;
use std::time::Instant;
use tokio::sync::broadcast;
use core_affinity; // Vamos usar essa biblioteca simples de novo

mod randomx_bindings;

const POOL_ADDR: &str = "pool.hashvault.pro:443";
const WALLET: &str = "O_TEU_ENDERECO_DE_CARTEIRA_AQUI";
const WORKER_NAME: &str = "WORKER_NAME"; 

static mut DATASET_GLOBAL: *mut randomx_bindings::RxDataset = ptr::null_mut();
static mut CACHE_GLOBAL: *mut randomx_bindings::RxCache = ptr::null_mut();
static mut FLAGS_GLOBAL: u32 = 0; 

#[derive(Clone, Debug)]
struct Job {
    id: String,
    blob: Vec<u8>,
    target_threshold: u64,
    difficulty_raw: u64,
}

#[derive(Debug)]
struct Solucao {
    job_id: String,
    nonce: u32,
    result_hash: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    // CONFIGURAÇÃO MANUAL BASEADA NO SEU XMRIG
    let threads_fisicas = 28; // XMRig mostrou que 28 é o número mágico
    println!("[Rusty] Iniciando V12 Manual: Forçando {} Threads Físicas (Cópia do XMRig)...", threads_fisicas);

    let (tx_job, _) = broadcast::channel::<Job>(16);
    let (tx_sol, mut rx_sol) = tokio::sync::mpsc::unbounded_channel::<Solucao>();

    // Lança threads 0 até 27
    for i in 0..threads_fisicas {
        let rx_job_thread = tx_job.subscribe(); 
        let tx_sol_thread = tx_sol.clone();
        
        // Em Linux, geralmente os cores 0-27 são físicos e 28-55 são lógicos (HT).
        // Vamos pegar os primeiros 28.
        let core_id = i; 

        thread::spawn(move || {
            // Trava a thread no núcleo (Pinning)
            let core_ids = core_affinity::get_core_ids().unwrap();
            // Proteção para não estourar o índice
            if i < core_ids.len() {
                core_affinity::set_for_current(core_ids[i]);
            }
            
            minerar_loop(i as u32, threads_fisicas, rx_job_thread, tx_sol_thread);
        });
    }

    let mut stream = TcpStream::connect(POOL_ADDR).await?;
    println!("[Rede] Conectado à Pool.");
    let (reader, mut writer) = stream.split();
    let mut line_reader = BufReader::new(reader);

    let login_payload = json!({
        "jsonrpc": "2.0", "id": 1, "method": "login",
        "params": { 
            "login": WALLET, 
            "pass": WORKER_NAME,
            "agent": "XMRig/6.0" 
        }
    });
    writer.write_all((login_payload.to_string() + "\n").as_bytes()).await?;

    let mut buffer = String::new();
    loop {
        tokio::select! {
            res = line_reader.read_line(&mut buffer) => {
                match res {
                    Ok(0) => break, 
                    Ok(_) => { processar_mensagem(&buffer, &tx_job); buffer.clear(); }
                    Err(e) => { println!("[Erro] {}", e); break; }
                }
            }
            Some(solucao) = rx_sol.recv() => {
                println!("\n[OURO] Share Válido! Nonce: {}", solucao.nonce);
                let submit_payload = json!({
                    "jsonrpc": "2.0", "id": 4, "method": "submit",
                    "params": {
                        "id": solucao.job_id, "job_id": solucao.job_id,
                        "nonce": hex::encode(solucao.nonce.to_le_bytes()), "result": solucao.result_hash
                    }
                });
                writer.write_all((submit_payload.to_string() + "\n").as_bytes()).await?;
            }
        }
    }
    Ok(())
}

fn processar_mensagem(raw_json: &str, tx: &broadcast::Sender<Job>) {
    let v: serde_json::Value = match serde_json::from_str(raw_json) { Ok(v) => v, Err(_) => return };

    if v.get("id") == Some(&json!(4)) && v.get("error").map_or(false, |e| e.is_null()) {
        println!("[$$$] >>> SHARE ACEITO! <<<");
    }

    if let Some(params) = v.get("params").or(v.get("result").and_then(|r| r.get("job"))) {
         if let Some(seed) = params.get("seed_hash") { inicializar_memoria_global(seed.as_str().unwrap_or("")); }
    }

    if v.get("method") == Some(&json!("job")) || (v.get("id") == Some(&json!(1)) && v.get("result").is_some()) {
        let params = if v.get("method") == Some(&json!("job")) { &v["params"] } else { &v["result"]["job"] };
        
        if let Some(blob_hex) = params.get("blob") {
            let job_id = params["job_id"].as_str().unwrap_or("?").to_string();
            let blob = hex::decode(blob_hex.as_str().unwrap()).unwrap_or_default();
            let target_str = params["target"].as_str().unwrap_or("ffffffff");
            let (threshold, diff_val) = parse_target_to_threshold(target_str);

            println!("[Rede] Job {} | Diff: {} | Distribuindo...", job_id, diff_val);
            let _ = tx.send(Job { id: job_id, blob, target_threshold: threshold, difficulty_raw: diff_val });
        }
    }
}

fn minerar_loop(id: u32, num_threads: usize, mut rx: broadcast::Receiver<Job>, tx_sol: tokio::sync::mpsc::UnboundedSender<Solucao>) {
    let mut current_job: Option<Job> = None;
    let stride = num_threads as u32;
    let mut nonce: u32 = id; 

    let mut local_vm: *mut randomx_bindings::RxVm = ptr::null_mut();
    let mut hash_output = [0u8; 32];
    let mut hashes = 0;
    let start = Instant::now();

    loop {
        if let Ok(job) = rx.try_recv() {
            current_job = Some(job);
            nonce = id; 
        }

        unsafe {
            if DATASET_GLOBAL.is_null() {
                thread::sleep(std::time::Duration::from_millis(100));
                continue;
            }

            if local_vm.is_null() {
                let flags = FLAGS_GLOBAL; 
                local_vm = randomx_bindings::randomx_create_vm(flags, CACHE_GLOBAL, DATASET_GLOBAL);
                // Fallback para flags minimas se falhar
                if local_vm.is_null() {
                    let flags_min = randomx_bindings::randomx_get_flags();
                    local_vm = randomx_bindings::randomx_create_vm(flags_min, CACHE_GLOBAL, DATASET_GLOBAL);
                }
                if local_vm.is_null() { break; }
            }

            if let Some(ref mut job) = current_job {
                let n_bytes = nonce.to_le_bytes();
                job.blob[39] = n_bytes[0]; job.blob[40] = n_bytes[1];
                job.blob[41] = n_bytes[2]; job.blob[42] = n_bytes[3];

                randomx_bindings::randomx_calculate_hash(
                    local_vm, job.blob.as_ptr() as *const libc::c_void, job.blob.len(), 
                    hash_output.as_mut_ptr() as *mut libc::c_void
                );

                let hash_top_64 = u64::from_le_bytes(hash_output[24..32].try_into().unwrap());
                if hash_top_64 < job.target_threshold {
                    let _ = tx_sol.send(Solucao {
                        job_id: job.id.clone(), nonce, result_hash: hex::encode(hash_output)
                    });
                }

                hashes += 1;
                if id == 0 && hashes % 10000 == 0 {
                    let rate = hashes as f64 / start.elapsed().as_secs_f64().max(1.0);
                    let total_est = rate * stride as f64;
                    print!("\r[Minerando] ~{:.2} H/s (28 Threads) | Diff {} ", total_est, job.difficulty_raw);
                }
                nonce = nonce.wrapping_add(stride);
            }
        }
    }
}

fn inicializar_memoria_global(seed_hex: &str) {
    if seed_hex.is_empty() { return; }
    let seed_bytes = hex::decode(seed_hex).unwrap_or_default();
    unsafe {
        if !DATASET_GLOBAL.is_null() { return; }
        
        println!("\n[Memória] Tentando alocar 2GB Globais...");
        let mut flags = randomx_bindings::randomx_get_flags();
        flags |= 1; 
        
        CACHE_GLOBAL = randomx_bindings::randomx_alloc_cache(flags);
        if CACHE_GLOBAL.is_null() {
            println!("[Aviso] Huge Pages falhou. Usando memória padrão (Lento).");
            flags = randomx_bindings::randomx_get_flags(); 
            CACHE_GLOBAL = randomx_bindings::randomx_alloc_cache(flags);
        }

        FLAGS_GLOBAL = flags;
        randomx_bindings::randomx_init_cache(CACHE_GLOBAL, seed_bytes.as_ptr() as *const libc::c_void, seed_bytes.len());
        DATASET_GLOBAL = randomx_bindings::randomx_alloc_dataset(flags);
        
        println!("[Memória] Preenchendo Dataset... (Aguarde)");
        let count = randomx_bindings::randomx_dataset_item_count();
        randomx_bindings::randomx_init_dataset(DATASET_GLOBAL, CACHE_GLOBAL, 0, count);
        
        let flags_val = FLAGS_GLOBAL;
        println!("[Memória] PRONTO. Flags usadas: {}\n", flags_val);
    }
}

fn parse_target_to_threshold(hex_target: &str) -> (u64, u64) {
    let mut bytes = hex::decode(hex_target).unwrap_or_default();
    while bytes.len() < 8 { bytes.push(0); }
    let difficulty_val = u64::from_le_bytes(bytes.try_into().unwrap());
    if difficulty_val == 0 { return (u64::MAX, 0); }
    (u64::MAX / difficulty_val, difficulty_val)
}