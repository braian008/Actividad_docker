import asyncio
import ssl
import logging
import os
import aiomqtt

# Configuración del logging
logging.basicConfig(
    format='%(asctime)s - [%(taskName)s] - %(levelname)s: %(message)s', 
    level=logging.INFO, 
    datefmt='%d/%m/%Y %H:%M:%S %z'
)

async def incrementar_contador(estado):
    """Incrementa el contador cada 3 segundos."""
    try:
        while True:
            await asyncio.sleep(3)
            estado["contador"] += 1
            logging.info(f"Contador sumado. Valor actual: {estado['contador']}")
    except asyncio.CancelledError:
        logging.info("Tarea de incremento detenida.")

async def publicar_estado(client, topico, estado):
    """Publica el estado del contador cada 5 segundos."""
    try:
        while True:
            await asyncio.sleep(5)
            valor = estado["contador"]
            await client.publish(topico, payload=str(valor))
            logging.info(f"Publicado en {topico}: {valor}")
    except asyncio.CancelledError:
        logging.info("Tarea de publicación detenida.")

async def procesar_mensaje(topico, payload):
    """Corrutina dedicada para atender el mensaje de un tópico específico."""
    logging.info(f"Mensaje procesado exitosamente: '{payload}'")

async def escuchar_suscripciones(client):
    """Escucha constantemente los mensajes entrantes y los despacha."""
    try:
        async for message in client.messages:
            topico_str = str(message.topic)
            payload_str = message.payload.decode('utf-8')
            
            asyncio.create_task(
                procesar_mensaje(topico_str, payload_str),
                name=f"Receptor-{topico_str}"
            )
    except asyncio.CancelledError:
        logging.info("Tarea de escucha detenida.")

async def main():
    # Variables de entorno
    servidor = os.environ['SERVIDOR']
    topico_sub = os.environ['TOPICO_SUB']
    topico_pub = os.environ['TOPICO_PUB']
    
    estado_compartido = {"contador": 0}
   
    tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls_context.verify_mode = ssl.CERT_REQUIRED
    tls_context.check_hostname = True
    tls_context.load_default_certs()

    logging.info("Conectando al broker MQTT...")

    # Un solo objeto cliente
    async with aiomqtt.Client(servidor, port=8883, tls_context=tls_context) as client:
        logging.info("Conexión exitosa.")
        
        # Suscribirse a los dos tópicos requeridos
        await client.subscribe(topico_sub)
        logging.info(f"Suscrito a: {topico_sub}")

        # Creación de las Tareas principales
        tarea_inc = asyncio.create_task(incrementar_contador(estado_compartido), name="Task-Incrementador")
        tarea_pub = asyncio.create_task(publicar_estado(client, topico_pub, estado_compartido), name="Task-Publicador")
        tarea_sub = asyncio.create_task(escuchar_suscripciones(client), name="Task-EscuchaPrincipal")

        # se mantiene todas las corrutinas corriendo en paralelo
        await asyncio.gather(tarea_inc, tarea_pub, tarea_sub)

if __name__ == "__main__":
    try:
        # Arranca la ejecución asíncrona
        asyncio.run(main())
    except KeyboardInterrupt:
        # Captura limpia del Ctrl-C
        print("\n[Sistema] Programa detenido correctamente por el usuario.")