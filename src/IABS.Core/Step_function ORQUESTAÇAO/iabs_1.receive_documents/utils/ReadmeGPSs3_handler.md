Fluxo Detalhado do Processamento Multitenant com GPS:
Invocação e Identificação:

Cliente chama a função Lambda com evento contendo dados do documento

Sistema identifica o tenant (usa padrão se não especificado)

Validação e Processamento por Origem:

Upload: Decodifica base64 e valida tamanho do arquivo

Email: Usa S3Handler para recuperar arquivo do S3 através da chave

Portal: Usa S3Handler para download do arquivo via URL

Extração de Metadados GPS:

Chama módulo GPS Extractor passando conteúdo e nome do arquivo

Recebe metadados GPS ou continua processamento mesmo se falhar

Armazenamento Inteligente no S3:

Gera chave estruturada: tenants/{tenant_id}/YYYY/MM/DD/{uuid}{ext}

Prepara metadados incluindo informações do tenant e dados GPS

Usa S3Handler para salvar no S3 com metadados enriquecidos

Resposta e Tratamento de Erros:

Retorna resposta detalhada com informações do arquivo salvo

Logs estruturados para auditoria em ambiente multitenant

Tratamento elegante de erros sem expor detalhes internos

Este diagrama mostra a integração completa entre a Lambda principal e o módulo GPSS3_Handler, destacando como as operações de S3 e extração GPS são encapsuladas para um processamento eficiente em ambiente multitenant.