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
ENV KAFKA_CLIENT_ID=opensky-consumer
ENV KAFKA_BROKERS=kafka-broker:9092
ENV KAFKA_GROUP_ID=opensky-consumers
ENV KAFKA_FLIGHT_TOPIC=flight-states
ENV BATCH_SIZE=100
ENV FLUSH_INTERVAL_MS=5000
ENV LOG_LEVEL=info

# Usuario no root para seguridad
USER node

# Comando para iniciar la aplicación
CMD ["node", "index.js"]