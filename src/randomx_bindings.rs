use libc::{c_void, size_t};

#[repr(C)]
pub struct RxCache { _private: [u8; 0] }

#[repr(C)]
pub struct RxDataset { _private: [u8; 0] }

#[repr(C)]
pub struct RxVm { _private: [u8; 0] }

#[link(name = "randomx")]
unsafe extern "C" {
    pub fn randomx_get_flags() -> u32;
    
    // --- CACHE ---
    pub fn randomx_alloc_cache(flags: u32) -> *mut RxCache;
    pub fn randomx_init_cache(cache: *mut RxCache, key: *const c_void, key_size: size_t);
    pub fn randomx_release_cache(cache: *mut RxCache);

    // --- DATASET (Os 2GB de memória) ---
    // Aloca o espaço na RAM
    pub fn randomx_alloc_dataset(flags: u32) -> *mut RxDataset;
    // Retorna quantos itens o dataset tem (geralmente milhões)
    pub fn randomx_dataset_item_count() -> u64;
    // Preenche a memória (Usa muito CPU!)
    pub fn randomx_init_dataset(dataset: *mut RxDataset, cache: *mut RxCache, start_item: u64, item_count: u64);
    // Libera a memória
    pub fn randomx_release_dataset(dataset: *mut RxDataset);

    // --- VM ---
    pub fn randomx_create_vm(flags: u32, cache: *mut RxCache, dataset: *mut RxDataset) -> *mut RxVm;
    pub fn randomx_destroy_vm(vm: *mut RxVm);
    pub fn randomx_calculate_hash(vm: *mut RxVm, input: *const c_void, input_size: size_t, output: *mut c_void);
}