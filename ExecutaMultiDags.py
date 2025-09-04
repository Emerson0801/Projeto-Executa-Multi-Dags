import requests
import base64
import json
import time
from datetime import datetime
from typing import List, Tuple, Dict, Any

def test_airflow_connection():
    
    AIRFLOW_URL = "ADICIONAR SUA URL AQUI"  # Exemplo: "http://localhost:8080"
    

    USERNAME = input("Usuário: ")
    PASSWORD = input("Senha: ")
    
    
    credentials = f"{USERNAME}:{PASSWORD}"
    encoded_credentials = base64.b64encode(credentials.encode()).decode()
    
    headers = {
        'Authorization': f'Basic {encoded_credentials}',
        'Content-Type': 'application/json'
    }
    
    print(" Testando conectividade e autenticação...")
    
    try:
        response = requests.get(f"{AIRFLOW_URL}/api/v1/version", headers=headers, timeout=10)
        if response.status_code == 200:
            version_info = response.json()
            print(f" Conexão OK - Airflow versão: {version_info.get('version', 'N/A')}")
            return True, headers, AIRFLOW_URL
        else:
            print(f"   Erro de autenticação: {response.status_code}")
            print(f"Resposta: {response.text}")
            return False, headers, AIRFLOW_URL
    except Exception as e:
        print(f"   Erro de conexão: {e}")
        return False, headers, AIRFLOW_URL

def get_dag_list() -> List[str]:
    """
    Obtém a lista de DAGs para executar
    """
    print("\n   Como você quer fornecer a lista de DAGs?")
    print("1. Digite manualmente (separadas por vírgula)")
    print("2. Carregar de um arquivo de texto")
    print("3. Lista pré-definida de exemplo")
    
    choice = input("Escolha uma opção (1-3): ").strip()
    
    if choice == "1":
        # Input manual
        dags_input = input("\n   Digite os IDs das DAGs separados por vírgula:\n")
        dag_list = [dag.strip() for dag in dags_input.split(',') if dag.strip()]
        
    elif choice == "2":
        # Arquivo de texto
        filename = input("\n   Digite o nome do arquivo (uma DAG por linha): ").strip()
        try:
            with open(filename, 'r', encoding='utf-8') as f:
                dag_list = [line.strip() for line in f.readlines() if line.strip()]
        except FileNotFoundError:
            print(f"   Arquivo '{filename}' não encontrado!")
            return []
        except Exception as e:
            print(f"   Erro ao ler arquivo: {e}")
            return []
            
    elif choice == "3":
        # Lista de exemplo
        dag_list = [
            "ExecuteTab_abate_mercosul",
            "trans_preparacao_dados_padrao_processo_abate",
            "exemplo_dag_3"
        ]
        print(f"\n   Lista de exemplo carregada:")
        for i, dag in enumerate(dag_list, 1):
            print(f"  {i}. {dag}")
        
        confirm = input("\nUsar esta lista? (s/n): ").lower()
        if confirm != 's':
            return []
    else:
        print("   Opção inválida!")
        return []
    
    return dag_list

def check_dag_exists(dag_id: str, headers: Dict, airflow_url: str) -> Tuple[bool, Dict]:
    """
    Verifica se uma DAG existe e retorna suas informações
    """
    try:
        response = requests.get(f"{airflow_url}/api/v1/dags/{dag_id}", headers=headers, timeout=10)
        if response.status_code == 200:
            dag_info = response.json()
            return True, dag_info
        elif response.status_code == 404:
            return False, {"error": "DAG não encontrada"}
        else:
            return False, {"error": f"Erro {response.status_code}: {response.text}"}
    except Exception as e:
        return False, {"error": f"Exceção: {str(e)}"}

def trigger_dag_batch(dag_id: str, headers: Dict, airflow_url: str, batch_number: int) -> Tuple[bool, Dict]:
    """
    Dispara uma DAG individual
    """
    run_id = f"batch_{batch_number}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    payload = {
        "dag_run_id": run_id
    }
    
    url = f"{airflow_url}/api/v1/dags/{dag_id}/dagRuns"
    
    try:
        response = requests.post(url, headers=headers, json=payload, timeout=30)
        
        if response.status_code == 200:
            result = response.json()
            return True, {
                "dag_run_id": result.get('dag_run_id'),
                "state": result.get('state'),
                "message": "Disparada com sucesso"
            }
        else:
            try:
                error_detail = response.json()
                return False, {"error": f"HTTP {response.status_code}", "details": error_detail}
            except:
                return False, {"error": f"HTTP {response.status_code}: {response.text}"}
                
    except Exception as e:
        return False, {"error": f"Exceção: {str(e)}"}

def execute_dag_batch(dag_list: List[str], headers: Dict, airflow_url: str):
    """
    Executa uma lista de DAGs em lote
    """
    if not dag_list:
        print("   Lista de DAGs vazia!")
        return
    
    print(f"\n   Iniciando execução em lote de {len(dag_list)} DAGs")
    print("="*60)
    
    # Configurações de execução
    print("\n Configurações de execução:")
    
    # Delay entre execuções
    try:
        delay = float(input("Delay entre execuções (segundos, 0 para sem delay): ") or "0")
    except ValueError:
        delay = 0
    
    # Comportamento em caso de erro
    print("\nEm caso de erro:")
    print("1. Parar execução")
    print("2. Continuar com as próximas DAGs")
    
    stop_on_error = input("Escolha (1-2): ").strip() == "1"
    
    # Resultados
    results = {
        "success": [],
        "failed": [],
        "not_found": [],
        "paused": []
    }
    
    batch_number = int(datetime.now().timestamp())
    
    print(f"\n Iniciando processamento...")
    print("="*60)
    
    for i, dag_id in enumerate(dag_list, 1):
        print(f"\n[{i}/{len(dag_list)}] Processando DAG: {dag_id}")
        print("-" * 40)
        
        # Verificar se a DAG existe
        dag_exists, dag_info = check_dag_exists(dag_id, headers, airflow_url)
        
        if not dag_exists:
            print(f"   DAG não encontrada: {dag_info.get('error', 'Erro desconhecido')}")
            results["not_found"].append({
                "dag_id": dag_id,
                "error": dag_info.get('error', 'Erro desconhecido')
            })
            
            if stop_on_error:
                print(" Parando execução devido a erro.")
                break
            continue
        
        # Verificar se está pausada
        is_paused = dag_info.get('is_paused', True)
        if is_paused:
            print(f"  DAG '{dag_id}' está pausada")
            results["paused"].append({
                "dag_id": dag_id,
                "status": "pausada"
            })
            
            # Perguntar se quer continuar (apenas para a primeira pausada)
            if not any(r["dag_id"] in [p["dag_id"] for p in results["paused"][:-1]] for r in results["paused"][:-1]):
                continue_paused = input("Continuar mesmo com DAGs pausadas? (s/n): ").lower()
                if continue_paused != 's' and stop_on_error:
                    print(" Parando execução.")
                    break
        
        # Tentar disparar a DAG
        success, result = trigger_dag_batch(dag_id, headers, airflow_url, batch_number)
        
        if success:
            print(f"✅ Sucesso! DAG Run ID: {result.get('dag_run_id')}")
            results["success"].append({
                "dag_id": dag_id,
                "dag_run_id": result.get('dag_run_id'),
                "state": result.get('state'),
                "timestamp": datetime.now().isoformat()
            })
        else:
            print(f"   Falha: {result.get('error', 'Erro desconhecido')}")
            if "details" in result:
                print(f"   Detalhes: {result['details']}")
            
            results["failed"].append({
                "dag_id": dag_id,
                "error": result.get('error', 'Erro desconhecido'),
                "details": result.get('details', '')
            })
            
            if stop_on_error:
                print(" Parando execução devido a erro.")
                break
        
        
        if delay > 0 and i < len(dag_list):
            print(f" Aguardando {delay} segundos...")
            time.sleep(delay)
    
    
    print_final_report(results)

def print_final_report(results: Dict):
    """
    Imprime relatório final da execução em lote
    """
    print("\n" + "="*60)
    print(" RELATÓRIO FINAL DA EXECUÇÃO EM LOTE")
    print("="*60)
    
    total = len(results["success"]) + len(results["failed"]) + len(results["not_found"])
    
    print(f" Resumo:")
    print(f"  • Total processadas: {total}")
    print(f"  • ✅ Sucesso: {len(results['success'])}")
    print(f"  •    Falhas: {len(results['failed'])}")
    print(f"  •  Não encontradas: {len(results['not_found'])}")
    print(f"  •   Pausadas: {len(results['paused'])}")
    
    if results["success"]:
        print(f"\n✅ DAGs executadas com sucesso:")
        for item in results["success"]:
            print(f"  • {item['dag_id']} -> {item['dag_run_id']}")
    
    if results["failed"]:
        print(f"\n   DAGs que falharam:")
        for item in results["failed"]:
            print(f"  • {item['dag_id']}: {item['error']}")
    
    if results["not_found"]:
        print(f"\n DAGs não encontradas:")
        for item in results["not_found"]:
            print(f"  • {item['dag_id']}: {item['error']}")
    
    if results["paused"]:
        print(f"\n⏸  DAGs pausadas:")
        for item in results["paused"]:
            print(f"  • {item['dag_id']}")
    
    # Salvar relatório em arquivo
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    filename = f"airflow_batch_report_{timestamp}.json"
    
    try:
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(results, f, indent=2, ensure_ascii=False)
        print(f"\n   Relatório salvo em: {filename}")
    except Exception as e:
        print(f"\n   Erro ao salvar relatório: {e}")

def main():
    print("   EXECUTOR EM LOTE DE DAGs DO AIRFLOW")
    print("="*60)
    
    # Testar conexão
    connection_ok, headers, airflow_url = test_airflow_connection()
    if not connection_ok:
        return
    
    # Obter lista de DAGs
    dag_list = get_dag_list()
    if not dag_list:
        print("   Nenhuma DAG fornecida. Saindo...")
        return
    
    print(f"\n   DAGs para executar ({len(dag_list)}):")
    for i, dag in enumerate(dag_list, 1):
        print(f"  {i}. {dag}")
    
    
    confirm = input(f"\n Confirma a execução de {len(dag_list)} DAGs? (s/n): ").lower()
    if confirm != 's':
        print("   Execução cancelada pelo usuário.")
        return
    
    
    execute_dag_batch(dag_list, headers, airflow_url)

if __name__ == "__main__":
    main()