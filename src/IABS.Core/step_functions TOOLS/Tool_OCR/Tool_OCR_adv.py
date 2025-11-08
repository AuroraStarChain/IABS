import boto3
import os
import time
import logging
from typing import Dict, List, Optional, Tuple
from PIL import Image
import json
import csv
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor
import uuid

# Configuração básica de logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

@dataclass
class TextractResult:
    """Classe para armazenar resultados estruturados do Textract"""
    raw_text: str
    lines: List[str]
    words: List[str]
    tables: List[List[List[str]]]
    forms: Dict[str, str]
    blocks: List[Dict]
    response_metadata: Dict

class TextractOCR:
    """
    Classe avançada para extração de texto usando Amazon Textract com:
    - Suporte a tabelas e formulários
    - Cache local de resultados
    - Processamento em lote
    - Integração com S3
    """
    
    def __init__(self, region_name: str = 'sa-east-1', profile_name: Optional[str] = None,
                 cache_dir: str = '.textract_cache', max_workers: int = 5):
        """
        Inicializa o cliente do Textract com configurações avançadas
        
        Args:
            region_name: Região AWS (padrão: 'sa-east-1' - São Paulo)
            profile_name: Nome do perfil AWS (opcional)
            cache_dir: Diretório para cache local de resultados
            max_workers: Número máximo de threads para processamento paralelo
        """
        try:
            # Configuração do cliente AWS
            session = (boto3.Session(profile_name=profile_name) if profile_name 
                      else boto3.Session())
            
            self.textract = session.client('textract', region_name=region_name)
            self.s3 = session.client('s3') if profile_name else boto3.client('s3')
            
            # Configurações avançadas
            self.cache_dir = cache_dir
            self.max_workers = max_workers
            os.makedirs(cache_dir, exist_ok=True)
            
            logging.info("Cliente Textract inicializado com sucesso")
            
        except Exception as e:
            logging.error(f"Erro ao inicializar cliente Textract: {str(e)}")
            raise

    def extract_text(self, file_path: str, features: List[str] = ['TABLES', 'FORMS'], 
                    use_cache: bool = True) -> TextractResult:
        """
        Extrai texto de um documento com suporte a features avançadas
        
        Args:
            file_path: Caminho para o arquivo ou URI S3 (s3://bucket/key)
            features: Lista de features para extração ('TABLES', 'FORMS', 'TEXT')
            use_cache: Usar cache local para evitar reprocessamento
            
        Returns:
            Objeto TextractResult com dados estruturados
        """
        # Verifica cache primeiro
        cache_key = self._generate_cache_key(file_path, features)
        if use_cache and (cached := self._load_from_cache(cache_key)):
            return cached

        # Determina se é um arquivo local ou S3
        if file_path.startswith('s3://'):
            response = self._process_s3_file(file_path, features)
        else:
            response = self._process_local_file(file_path, features)

        # Processa resposta e salva em cache
        result = self._process_response(response, features)
        if use_cache:
            self._save_to_cache(cache_key, result)
            
        return result

    def batch_process(self, file_paths: List[str], **kwargs) -> Dict[str, TextractResult]:
        """
        Processa múltiplos documentos em paralelo
        
        Args:
            file_paths: Lista de caminhos para arquivos
            kwargs: Argumentos adicionais para extract_text
            
        Returns:
            Dicionário com resultados (file_path -> TextractResult)
        """
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {executor.submit(self.extract_text, fp, **kwargs): fp 
                      for fp in file_paths}
            
            results = {}
            for future in futures:
                try:
                    results[futures[future]] = future.result()
                except Exception as e:
                    logging.error(f"Erro processando {futures[future]}: {str(e)}")
                    results[futures[future]] = None
                    
            return results

    def _process_local_file(self, file_path: str, features: List[str]) -> Dict:
        """Processa arquivo local"""
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Arquivo não encontrado: {file_path}")

        try:
            with open(file_path, 'rb') as document:
                file_bytes = document.read()

            # Verifica se é PDF (requer processamento assíncrono)
            if file_path.lower().endswith('.pdf'):
                return self._process_pdf(file_bytes, features)
                
            # Para imagens, podemos usar processamento síncrono
            return self._process_image(file_bytes, features)
            
        except Exception as e:
            logging.error(f"Erro ao processar arquivo local: {str(e)}")
            raise

    def _process_s3_file(self, s3_uri: str, features: List[str]) -> Dict:
        """Processa arquivo do S3"""
        try:
            bucket, key = self._parse_s3_uri(s3_uri)
            
            # Baixa arquivo temporariamente para memória
            response = self.s3.get_object(Bucket=bucket, Key=key)
            file_bytes = response['Body'].read()
            
            if key.lower().endswith('.pdf'):
                return self._process_pdf(file_bytes, features)
            else:
                return self._process_image(file_bytes, features)
                
        except Exception as e:
            logging.error(f"Erro ao processar arquivo S3 {s3_uri}: {str(e)}")
            raise

    def _process_image(self, image_bytes: bytes, features: List[str]) -> Dict:
        """Processa imagem com as features solicitadas"""
        if 'TABLES' in features or 'FORMS' in features:
            # Usa AnalyzeDocument para features avançadas
            return self.textract.analyze_document(
                Document={'Bytes': image_bytes},
                FeatureTypes=features
            )
        else:
            # Usa detect_document_text para extração simples de texto
            return self.textract.detect_document_text(
                Document={'Bytes': image_bytes}
            )

    def _process_pdf(self, pdf_bytes: bytes, features: List[str]) -> Dict:
        """Processa PDF (assíncrono)"""
        job_id = self.textract.start_document_analysis(
            Document={'Bytes': pdf_bytes},
            FeatureTypes=features
        )['JobId']
        
        return self._wait_for_job_completion(job_id)

    def _wait_for_job_completion(self, job_id: str, max_tries: int = 30, 
                               wait_interval: int = 5) -> Dict:
        """Aguarda conclusão de job assíncrono"""
        for _ in range(max_tries):
            response = self.textract.get_document_analysis(JobId=job_id)
            status = response['JobStatus']
            
            if status == 'SUCCEEDED':
                return response
            elif status in ['FAILED', 'PARTIAL_SUCCESS']:
                raise Exception(f"Processamento falhou: {response.get('StatusMessage', 'Sem mensagem')}")
            
            time.sleep(wait_interval)

        raise TimeoutError("Tempo limite excedido aguardando processamento")

    def _process_response(self, response: Dict, features: List[str]) -> TextractResult:
        """Processa resposta do Textract para estruturação dos dados"""
        blocks = response.get('Blocks', [])
        
        # Extrai texto básico
        raw_text = '\n'.join(b['Text'] for b in blocks if b['BlockType'] == 'LINE')
        
        # Extrai linhas e palavras
        lines = [b['Text'] for b in blocks if b['BlockType'] == 'LINE']
        words = [b['Text'] for b in blocks if b['BlockType'] == 'WORD']
        
        # Extrai tabelas se solicitado
        tables = []
        if 'TABLES' in features:
            tables = self._extract_tables(blocks)
            
        # Extrai formulários se solicitado
        forms = {}
        if 'FORMS' in features:
            forms = self._extract_forms(blocks)
            
        return TextractResult(
            raw_text=raw_text,
            lines=lines,
            words=words,
            tables=tables,
            forms=forms,
            blocks=blocks,
            response_metadata=response.get('ResponseMetadata', {})
        )

    def _extract_tables(self, blocks: List[Dict]) -> List[List[List[str]]]:
        """Extrai dados de tabelas da resposta do Textract"""
        tables = []
        
        # Agrupa células por tabela
        for block in blocks:
            if block['BlockType'] == 'TABLE':
                cells = [b for b in blocks 
                        if b.get('ParentId') == block['Id'] and b['BlockType'] == 'CELL']
                
                # Organiza células em grid
                max_row = max(c['RowIndex'] for c in cells)
                max_col = max(c['ColumnIndex'] for c in cells)
                
                table = [[None for _ in range(max_col)] for _ in range(max_row)]
                
                for cell in cells:
                    # Obtém texto da célula (pode ter múltiplas palavras)
                    cell_text = ' '.join(
                        w['Text'] for w in blocks 
                        if w.get('ParentId') == cell['Id'] and w['BlockType'] == 'WORD'
                    )
                    table[cell['RowIndex']-1][cell['ColumnIndex']-1] = cell_text
                
                tables.append(table)
                
        return tables

    def _extract_forms(self, blocks: List[Dict]) -> Dict[str, str]:
        """Extrai pares chave-valor de formulários"""
        forms = {}
        key_map = {}
        value_map = {}
        
        # Mapeia blocos do tipo KEY_VALUE_SET
        for block in blocks:
            if block['BlockType'] == 'KEY_VALUE_SET':
                if 'KEY' in block['EntityTypes']:
                    key_map[block['Id'] = block
                else:
                    value_map[block['Id'] = block
        
        # Relaciona chaves e valores
        for _, key_block in key_map.items():
            value_block = next(
                (v for v in value_map.values() 
                 if v.get('Relationships', [{}])[0].get('Ids', [None])[0] == key_block['Id']),
                None
            )
            
            if value_block:
                key_text = ' '.join(
                    w['Text'] for w in blocks 
                    if w.get('ParentId') == key_block['Id'] and w['BlockType'] == 'WORD'
                )
                value_text = ' '.join(
                    w['Text'] for w in blocks 
                    if w.get('ParentId') == value_block['Id'] and w['BlockType'] == 'WORD'
                )
                forms[key_text] = value_text
                
        return forms

    def _generate_cache_key(self, file_path: str, features: List[str]) -> str:
        """Gera chave única para cache baseada no arquivo e features"""
        file_id = file_path.replace('/', '_').replace(':', '_')
        features_hash = hash(tuple(sorted(features)))
        return f"{file_id}_{features_hash}.json"

    def _save_to_cache(self, cache_key: str, result: TextractResult) -> None:
        """Salva resultado no cache local"""
        cache_path = os.path.join(self.cache_dir, cache_key)
        try:
            with open(cache_path, 'w') as f:
                json.dump({
                    'raw_text': result.raw_text,
                    'lines': result.lines,
                    'words': result.words,
                    'tables': result.tables,
                    'forms': result.forms,
                    'metadata': result.response_metadata
                }, f)
        except Exception as e:
            logging.warning(f"Erro salvando cache: {str(e)}")

    def _load_from_cache(self, cache_key: str) -> Optional[TextractResult]:
        """Carrega resultado do cache local se existir"""
        cache_path = os.path.join(self.cache_dir, cache_key)
        if os.path.exists(cache_path):
            try:
                with open(cache_path, 'r') as f:
                    data = json.load(f)
                    return TextractResult(
                        raw_text=data['raw_text'],
                        lines=data['lines'],
                        words=data['words'],
                        tables=data['tables'],
                        forms=data['forms'],
                        blocks=[],
                        response_metadata=data.get('metadata', {})
                    )
            except Exception as e:
                logging.warning(f"Erro lendo cache: {str(e)}")
        return None

    def _parse_s3_uri(self, s3_uri: str) -> Tuple[str, str]:
        """Extrai bucket e key de uma URI S3"""
        if not s3_uri.startswith('s3://'):
            raise ValueError("URI S3 deve começar com s3://")
        parts = s3_uri[5:].split('/', 1)
        return parts[0], parts[1] if len(parts) > 1 else ''

    def export_to_csv(self, result: TextractResult, output_path: str) -> None:
        """Exporta tabelas para arquivo CSV"""
        if not result.tables:
            logging.warning("Nenhuma tabela encontrada para exportar")
            return

        for i, table in enumerate(result.tables):
            filename = f"{output_path}_table_{i+1}.csv"
            with open(filename, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerows(table)
            logging.info(f"Tabela {i+1} exportada para {filename}")

    @staticmethod
    def validate_file(file_path: str) -> bool:
        """Valida se arquivo é compatível com Textract"""
        try:
            if file_path.lower().endswith(('.png', '.jpg', '.jpeg')):
                with Image.open(file_path) as img:
                    return img.format in ['JPEG', 'PNG'] and max(img.size) <= 5000
            elif file_path.lower().endswith('.pdf'):
                return os.path.getsize(file_path) <= 50 * 1024 * 1024  # 50MB limite
            return False
        except Exception:
            return False


# Exemplo de uso avançado
if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Extrai texto de documentos usando Amazon Textract com features avançadas',
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    parser.add_argument('file_path', help='Caminho para o arquivo (PNG, JPG, PDF) ou URI S3')
    parser.add_argument('--region', default='sa-east-1', help='Região AWS')
    parser.add_argument('--features', nargs='+', default=['TABLES', 'FORMS', 'TEXT'],
                       help='Features para extração (TABLES, FORMS, TEXT)')
    parser.add_argument('--no-cache', action='store_false', dest='use_cache',
                       help='Desativa cache de resultados')
    parser.add_argument('--export-csv', help='Caminho para exportar tabelas como CSV')
    args = parser.parse_args()

    try:
        # Inicializa cliente com cache
        ocr = TextractOCR(region_name=args.region, cache_dir='.textract_cache')
        
        # Processa documento
        result = ocr.extract_text(
            args.file_path,
            features=args.features,
            use_cache=args.use_cache
        )
        
        # Exibe resultados
        print("\n=== Texto Extraído ===")
        print(result.raw_text[:1000] + "..." if len(result.raw_text) > 1000 else result.raw_text)
        
        if args.features:
            print(f"\n=== Features ({', '.join(args.features)}) ===")
            
            if 'FORMS' in args.features and result.forms:
                print("\nFormulários detectados:")
                for key, value in result.forms.items():
                    print(f"- {key}: {value}")
            
            if 'TABLES' in args.features and result.tables:
                print(f"\n{len(result.tables)} tabelas detectadas")
                if args.export_csv:
                    ocr.export_to_csv(result, args.export_csv)
                    print(f"Tabelas exportadas para {args.export_csv}_table_*.csv")
        
        print("\n=== Estatísticas ===")
        print(f"Total de linhas: {len(result.lines)}")
        print(f"Total de palavras: {len(result.words)}")
        print(f"Tempo de resposta: {result.response_metadata.get('RetryAttempts', 0)}ms")
        
    except Exception as e:
        logging.error(f"Erro durante processamento: {str(e)}")
        exit(1)