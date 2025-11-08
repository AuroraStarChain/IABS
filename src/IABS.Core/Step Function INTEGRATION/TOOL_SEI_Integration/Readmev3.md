| Recurso                     | Descrição                                                                                                                       |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| **Integração real com SEI** | Suporte a chamadas REST e SOAP, com headers de autenticação configuráveis.                                                      |
| **Fallback automático**     | Se a chamada ao SEI real falhar, retorna resultado SIMULADO, indicando a causa (ex: “PJe fora do ar”, “Falha de autenticação”). |
| **Configuração via ENV**    | `SEI_ENDPOINT_URL`, `SEI_AUTH_TYPE`, `SEI_AUTH_TOKEN` e `SEI_WSDL_PATH`.                                                        |
| **Modo híbrido**            | Em produção (`SIMULATE=0`), tenta chamada real; em caso de falha, gera resultado simulado.                                      |
| **Logs enriquecidos**       | Inclui `CorrelationID`, `TenantID` e `CaseID` em todas as etapas para rastreabilidade.                                          |
