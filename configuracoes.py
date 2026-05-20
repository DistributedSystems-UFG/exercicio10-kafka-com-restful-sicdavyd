import os

# Kafka
_HOST_KAFKA = os.getenv('KAFKA_HOST', 'localhost')
_PORTA_KAFKA = os.getenv('KAFKA_PORT', '9092')
BROKER = f"{_HOST_KAFKA}:{_PORTA_KAFKA}"

# Tópicos
TOPICO_BRUTO   = 'raw_temps'        # sensor → processador
TOPICO_TRATADO = 'processed_temps'  # processador → servidor

# REST
API_HOST = os.getenv('API_HOST', 'localhost')
API_PORT = int(os.getenv('API_PORT', '5000'))

# Banco
ARQUIVO_DB = os.getenv('DB_PATH', 'temperaturas.db')
