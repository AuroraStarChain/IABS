iabs_ai_analysis_agent_v6.py.

Nesta v6 acrescentei:

Classificação de process_type (administrativo, judicial, tributário) com base em termos detectados (via BERTimbau ou Claude).

Tabela de mapeamento de termos-chave → tipo de processo.

Inclusão de process_type no payload de saída (para ser usado no roteamento do Step Function ORQUESTAÇÃO → TOOLS ou INTEGRATION_EXTERNA).

Log estruturado da decisão de classificação.

iferenças da v5 para a v6:

Adicionei PROCESS_TYPE_RULES com termos-chave.

Nova função classify_process_type() que retorna judicial, tributario ou administrativo.

process_type agora faz parte da saída JSON.

Logs estruturados indicam a decisão da classificação.

iabs_ai_analysis_agent_v6.py mantém compatibilidade com o fluxo anterior.