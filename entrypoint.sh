#!/bin/sh

# --reload solo per lo sviluppo (UVICORN_RELOAD=1): in produzione, senza
# watchfiles nell'immagine, uvicorn ripiega su StatReload e controlla i file
# di continuo, consumando CPU anche a server fermo.
RELOAD=""
if [ "${UVICORN_RELOAD:-0}" = "1" ]; then
    RELOAD="--reload"
fi

while true; do
    echo "Avvio Uvicorn..."

    uvicorn main:app --proxy-headers --port 5000 --host 0.0.0.0 --forwarded-allow-ips "*" $RELOAD
    echo "Uvicorn terminato con codice $?. Riavvio tra 5 secondi..."
    sleep 5
done
