FROM node:23-alpine3.21

# Crear directorio de la aplicación
WORKDIR /app

# Instalar dependencias
COPY package*.json ./
RUN npm install --only=production

# Copiar código fuente
COPY . .

# Variables de entorno por defecto
ENV NODE_ENV=production
ENV OPENSKY_REQUEST_INTERVAL=10000
ENV KAFKA_CLIENT_ID=opensky-producer
ENV KAFKA_BROKERS=kafka-broker:9092
ENV KAFKA_FLIGHT_TOPIC=flight-states
ENV LOG_LEVEL=info
ENV NODE_OPTIONS="--max-old-space-size=1024"
ENV MAX_FLIGHTS_TO_PROCESS=1000
ENV MAX_CONCURRENT_PUBLISH=50
ENV PUBLISH_RETRY_COUNT=3
ENV OPENSKY_TIMEOUT=10000
ENV OPENSKY_MAX_RETRIES=3
ENV KAFKAJS_NO_PARTITIONER_WARNING=1

# Crear un directorio para la supervisión de salud
RUN mkdir -p /app/health
RUN echo "OK" > /app/health/status

# Verificación de salud
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
  CMD cat /app/health/status || exit 1

# Usuario no root para seguridad
USER node

# Comando para iniciar la aplicación
CMD ["node", "index.js"]