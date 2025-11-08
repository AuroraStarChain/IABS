# test_sam_local.py
#!/usr/bin/env python3
"""
Script de testes para SAM Local da arquitetura HITL
"""

import json
import boto3
from unittest.mock import patch, MagicMock
from lambda_function import lambda_handler, HITLProcessor

def test_lambda_handler_success():
    """Teste do Lambda handler com sucesso"""
    print("Testando Lambda handler - Cenário de sucesso...")
    
    event = {
        'document_key': 'test-document.pdf',
        'document_type': 'contract'
    }
    
    with patch.object(HITLProcessor, 'process_document') as mock_process:
        mock_process.return_value = {
            'status': 'completed_automatically',
            'process_id': 'test-process-id',
            'results': {'confidence': 0.95}
        }
        
        result = lambda_handler(event, None)
        
        assert result['statusCode'] == 200
        assert 'test-process-id' in str(result['body'])
        print("✓ Lambda handler success test passed")

def test_lambda_handler_error():
    """Teste do Lambda handler com erro"""
    print("Testando Lambda handler - Cenário de erro...")
    
    event = {
        'document_key': 'test-document.pdf'
    }
    
    with patch.object(HITLProcessor, 'process_document') as mock_process:
        mock_process.side_effect = Exception("Test error")
        
        result = lambda_handler(event, None)
        
        assert result['statusCode'] == 500
        assert 'simulated_data' in str(result['body'])
        print("✓ Lambda handler error test passed")

def test_sam_local_invoke():
    """Teste de invocação SAM Local simulada"""
    print("Testando invocação SAM Local...")
    
    # Simular evento S3 para teste
    s3_event = {
        'Records': [
            {
                's3': {
                    'bucket': {'name': 'test-bucket'},
                    'object': {'key': 'test-document.pdf'}
                }
            }
        ]
    }
    
    # Testar processamento
    processor = HITLProcessor()
    
    with patch('boto3.client') as mock_client:
        # Mock dos serviços AWS
        mock_s3 = MagicMock()
        mock_dynamo = MagicMock()
        mock_a2i = MagicMock()
        
        mock_client.side_effect = [mock_s3, mock_dynamo, mock_a2i]
        
        # Configurar mocks
        mock_s3.get_object.return_value = {
            'Body': MagicMock(read=MagicMock(return_value=b'test content'))
        }
        
        result = processor.process_document('test-document.pdf', 'contract')
        
        assert 'process_id' in result
        print("✓ SAM Local invoke test passed")

def test_error_simulation():
    """Teste de simulação de dados em caso de erro"""
    print("Testando simulação de dados de erro...")
    
    processor = HITLProcessor()
    simulated_data = processor._simulate_error_data('test-doc.pdf', 'Test error')
    
    assert simulated_data['simulated_processing'] == True
    assert 'test-doc.pdf' in simulated_data['original_document']
    assert 'Test error' in simulated_data['error_message']
    print("✓ Error simulation test passed")

if __name__ == "__main__":
    print("Executando testes SAM Local...\n")
    
    try:
        test_lambda_handler_success()
        test_lambda_handler_error()
        test_sam_local_invoke()
        test_error_simulation()
        
        print("\n🎉 Todos os testes passaram!")
        print("\nPara executar com SAM Local:")
        print("1. sam build")
        print("2. sam local invoke HITLProcessorFunction -e events/event.json")
        print("3. sam local start-api para testar endpoint HTTP")
        
    except Exception as e:
        print(f"\n❌ Erro nos testes: {str(e)}")
        raise       
# Fim do arquivo test_sam_local.py
