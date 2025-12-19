import os, time, requests, threading
from flask import Flask, request, jsonify
from heapq import heappush, heappop
from queue import Queue

app = Flask(__name__)

# --- CONFIGURAÇÕES DE AMBIENTE ---
MY_NAME = os.environ.get("HOSTNAME", "processo-0")
MY_ID = int(MY_NAME.split('-')[1])
TOTAL_PROCESSES = 3
# DNS interno do Kubernetes: processo-X.distribuido-service
PEERS = [f"http://processo-{i}.distribuido-service:5000" for i in range(TOTAL_PROCESSES)]

# --- ESTADO GLOBAL ---
clock = 0
msg_queue = []     # Fila de prioridade (timestamp, process_id, mensagem)
is_delayed = False # Controle para o teste de atraso (Q1)

# Exclusão Mútua (Q2 - Centralizado)
lock_owner = -1 
waiting_queue = Queue()
is_resource_busy = False

# Eleição (Q3 - Bully)
coordinator = 2 # Começa com o processo de maior ID

# --- UTILITÁRIOS ---
def get_next_clock():
    global clock
    clock += 1
    return clock

# --- Q1: MULTICAST COM ORDENAÇÃO TOTAL (LAMPORT) ---
@app.route('/multicast', methods=['POST'])
def receive_multicast():
    global clock, is_delayed
    if is_delayed:
        return "Processo atrasado (simulação)", 500
    
    data = request.json
    clock = max(clock, data['clock']) + 1
    # Adiciona na fila de prioridade
    heappush(msg_queue, (data['clock'], data['sender'], data['msg']))
    print(f"[MULTICAST] Recebi de {data['sender']} no clock {data['clock']}. Fila: {len(msg_queue)}")
    return jsonify({"status": "ACK", "from": MY_ID}), 200

@app.route('/send_all', methods=['GET'])
def start_multicast():
    ts = get_next_clock()
    acks = 0
    print(f"[MULTICAST] Iniciando envio: clock {ts}")
    for p in PEERS:
        try:
            r = requests.post(f"{p}/multicast", json={"clock": ts, "sender": MY_ID, "msg": "EVENTO_TOTAL"}, timeout=1)
            if r.status_code == 200: acks += 1
        except: continue
    return f"Multicast enviado! ACKs recebidos: {acks}/{TOTAL_PROCESSES}"

# --- Q2: EXCLUSÃO MÚTUA DISTRIBUÍDA (CENTRALIZADO) ---
# O processo-0 será o coordenador do recurso
@app.route('/request_lock', methods=['POST'])
def handle_lock_request():
    global is_resource_busy
    if MY_ID != 0: return "Eu nao sou o coordenador", 400
    
    req_id = request.json['process_id']
    if not is_resource_busy:
        is_resource_busy = True
        print(f"[MUTEX] ACESSO CONCEDIDO ao processo {req_id}")
        return jsonify({"status": "GRANTED"}), 200
    else:
        waiting_queue.put(req_id)
        print(f"[MUTEX] Processo {req_id} colocado na fila de espera.")
        return jsonify({"status": "QUEUED"}), 200

@app.route('/release_lock', methods=['POST'])
def handle_lock_release():
    global is_resource_busy
    if MY_ID != 0: return "Eu nao sou o coordenador", 400
    
    if not waiting_queue.empty():
        next_p = waiting_queue.get()
        print(f"[MUTEX] RECURSO LIBERADO. Proximo na fila: {next_p}")
        return jsonify({"next_process": next_p}), 200
    
    is_resource_busy = False
    print("[MUTEX] RECURSO LIVRE (sem fila).")
    return "OK", 200

# --- Q3: ELEIÇÃO DE LÍDER (BULLY ALGORITHM) ---
@app.route('/election', methods=['POST'])
def handle_election():
    sender_id = request.json['sender_id']
    if MY_ID > sender_id:
        # Se eu sou maior, eu "venco" o sender e inicio minha propria eleicao
        return jsonify({"status": "ALIVE"}), 200
    return "ID menor ou igual", 404

@app.route('/set_coordinator', methods=['POST'])
def set_coord():
    global coordinator
    coordinator = request.json['coordinator']
    print(f"[ELEICAO] Novo coordenador definido: {coordinator}")
    return "OK", 200

# --- CONTROLE DE TESTE ---
@app.route('/set_delay', methods=['POST'])
def set_delay():
    global is_delayed
    is_delayed = request.json['active']
    return f"Status de atraso do processo {MY_ID}: {is_delayed}"

if __name__ == "__main__":
    print(f"Processo {MY_ID} online.")
    app.run(host='0.0.0.0', port=5000)