#!/bin/sh

echo "Iniciando servicio de sincronización Hive (Protocol Aware)..."

# --- Apagado ordenado ---
# Este script es PID 1 dentro del contenedor y el kernel no aplica la acción por
# defecto de SIGTERM a PID 1: sin un trap explícito la señal se descarta y el
# runtime acaba enviando SIGKILL (salida 137, observada al apagar el banco v1).
# Además, un `sleep` en primer plano retrasa la ejecución del trap hasta que
# termina; por eso todas las esperas usan `sleep & wait`, que sí es interrumpible.
DETENIENDO=0
al_terminar() {
    DETENIENDO=1
    echo "$(date): SIGTERM recibido, finalizando el ciclo actual y saliendo..."
}
trap al_terminar TERM INT

esperar() {
    sleep "$1" &
    wait $! 2>/dev/null
}

# Esperar a que Trino esté listo
esperar 15
[ "$DETENIENDO" = "1" ] && exit 0

while [ "$DETENIENDO" = "0" ]; do
    echo "$(date): Iniciando sincronización..."
    
    # 1. Enviar la consulta inicial
    RESPONSE=$(curl -s -X POST \
      http://trino:8080/v1/statement \
      -H "Content-Type: text/plain" \
      -H "X-Trino-User: hive" \
      -d "CALL hive.system.sync_partition_metadata('default', 'trazas_logs_v5', 'ADD')")

    # 2. Extraer el ID de la consulta para seguimiento
    QUERY_ID=$(echo "$RESPONSE" | grep -o '"id":"[^"]*' | cut -d'"' -f4)
    NEXT_URI=$(echo "$RESPONSE" | grep -o '"nextUri":"[^"]*' | cut -d'"' -f4)

    if [ -z "$QUERY_ID" ]; then
        echo "$(date): ERR - No se pudo iniciar la consulta. Respuesta: $RESPONSE"
    else
        echo "$(date): Consulta iniciada ID: $QUERY_ID"
        
        # 3. Bucle de seguimiento (Poll nextUri)
        # Mientras exista un nextUri, seguimos consultando para mantener la query viva
        while [ ! -z "$NEXT_URI" ] && [ "$DETENIENDO" = "0" ]; do
            # echo "Poll: $NEXT_URI"
            RESPONSE=$(curl -s "$NEXT_URI")
            
            # Extraer el siguiente URI (si existe)
            NEXT_URI=$(echo "$RESPONSE" | grep -o '"nextUri":"[^"]*' | cut -d'"' -f4)
            
            # Verificar estado final
            STATE=$(echo "$RESPONSE" | grep -o '"state":"[^"]*' | cut -d'"' -f4)
            
            if [ "$STATE" = "FINISHED" ]; then
                echo "$(date): Sincronización finalizada con éxito."
                break
            fi
            
            if [ "$STATE" = "FAILED" ]; then
                ERROR_MSG=$(echo "$RESPONSE" | grep -o '"message":"[^"]*' | cut -d'"' -f4)
                echo "$(date): ERR - Consulta fallida: $ERROR_MSG"
                break
            fi
            
            # Pequeña espera entre polls para no saturar
            esperar 1
        done
    fi

    [ "$DETENIENDO" = "1" ] && break

    echo "$(date): Esperando 60s para la próxima sincronización..."
    esperar 60
done

echo "$(date): sincronizador detenido limpiamente."
exit 0
