#!/bin/bash

echo ">>> ATIVANDO MODO TURBO XEON <<<"

# 1. Carregar o módulo MSR do Kernel
sudo modprobe msr

# 2. Desativar Prefetchers (O SEGREDO DO XMRIG)
# O registro 0x1a4 controla os prefetchers. Escrever 15 (binário 1111) desliga os 4 tipos.
# O flag -a aplica em TODOS os núcleos.
echo "[1/3] Desativando Hardware Prefetchers..."
sudo wrmsr -a 0x1a4 15

# 3. Forçar CPU em Performance Máxima
# Servidores gostam de economizar energia e baixar o clock. Vamos proibir isso.
echo "[2/3] Definindo Governador de Performance..."
sudo cpupower frequency-set -g performance

# 4. Rodar o Minerador com NUMA Interleave
echo "[3/3] Iniciando RustyMiner..."
# Certifique-se de que o caminho do binário está correto
sudo numactl --interleave=all ./target/release/rusty_monero_raem
