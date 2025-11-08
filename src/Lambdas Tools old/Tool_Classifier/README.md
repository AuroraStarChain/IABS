Como usar
Evento direto com texto:

json
Copiar
Editar
{
  "text": "Este é um contrato de prestação de serviço."
}
Evento com referência S3:

json
Copiar
Editar
{
  "s3_bucket": "meu-bucket",
  "s3_key": "documentos/contrato.txt"
}
Se desejar, posso gerar o pacote .zip para deploy ou preparar o sam build e sam deploy. Deseja isso?







Você disse:
sam build e sam deploy


O ChatGPT disse:
Aqui está um guia completo para compilar (sam build) e implantar (sam deploy) o projeto com AWS SAM (Serverless Application Model), assumindo que você já possui o projeto do Lambda (como Tool_Classifier com template.yaml configurado corretamente).

✅ Pré-requisitos
AWS CLI configurado (aws configure)

AWS SAM CLI instalado (sam --version)

Docker instalado (necessário se estiver usando runtime baseado em contêiner)

Permissões para criar/atualizar recursos como Lambda, IAM, S3

🛠️ 1. Build do projeto
bash

sam build
O comando sam build:

Compila seu código-fonte

Resolve dependências (ex: requirements.txt no Python)

Gera uma pasta .aws-sam com o código preparado para deploy

🚀 2. Deploy do projeto
Se for a primeira vez implantando, use:

bash

sam deploy --guided
Você será solicitado a fornecer:

Nome da stack (ex: iabs-tool-classifier)

Região AWS (ex: us-east-1)

Nome do bucket S3 para artefatos do Lambda

Se deseja permitir que o SAM crie roles IAM

Parâmetros do template (se houver)

Depois disso, será gerado um arquivo samconfig.toml com as configurações salvas.

Para próximos deploys, basta usar:

bash

sam deploy
Isso reutiliza as configurações anteriores do samconfig.toml.

✅ Verificação
Após o deploy:

bash

aws cloudformation describe-stacks --stack-name iabs-tool-classifier
Ou veja no console:

Acesse https://console.aws.amazon.com/lambda

Veja sua função Lambda criada

Teste com o payload desejado