#!/bin/bash

# Verificar si se pasó el número de vuelta como argumento
if [ -z "$1" ]; then
  echo "Error: Debes indicar el número de vuelta."
  echo "Uso: ./export_lap.sh <numero_de_vuelta>"
  echo "Ejemplo: ./export_lap.sh 5"
  exit 1
fi

LAP_NUM=$1
OUTPUT_FILE="vuelta_${LAP_NUM}.csv"

echo "Extraiendo telemetría para la vuelta $LAP_NUM desde la base de datos..."

# Ejecutar el comando COPY dentro del contenedor de PostgreSQL
docker exec telemetry_db psql -U iracing -d iracing -c "\copy (SELECT * FROM telemetry_logs WHERE lap_number = $LAP_NUM ORDER BY time ASC) TO STDOUT WITH CSV HEADER" > "$OUTPUT_FILE"

echo "¡Listo! La telemetría ha sido exportada al archivo: $OUTPUT_FILE"
