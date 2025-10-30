// src/infrastructure/config/kafka.js
/**
 * Configuración para la conexión a Kafka
 */
export const kafkaConfig = {
  clientId: process.env.KAFKA_CLIENT_ID || 'opensky-consumer',
  brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
  groupId: process.env.KAFKA_GROUP_ID || 'opensky-consumers',
  topic: process.env.KAFKA_FLIGHT_TOPIC || 'flight-states',
  ssl: process.env.KAFKA_SSL === 'true',
  sasl: process.env.KAFKA_SASL === 'true' ? {
    mechanism: process.env.KAFKA_SASL_MECHANISM || 'plain',
    username: process.env.KAFKA_SASL_USERNAME || '',
    password: process.env.KAFKA_SASL_PASSWORD || ''
  } : undefined,
  // Opciones específicas del consumidor
  sessionTimeout: parseInt(process.env.KAFKA_SESSION_TIMEOUT || '30000', 10),
  heartbeatInterval: parseInt(process.env.KAFKA_HEARTBEAT_INTERVAL || '3000', 10),
  maxWaitTimeInMs: parseInt(process.env.KAFKA_MAX_WAIT_TIME || '1000', 10),
  maxBytesPerPartition: parseInt(process.env.KAFKA_MAX_BYTES_PER_PARTITION || '1048576', 10), // 1MB
  autoCommit: process.env.KAFKA_AUTO_COMMIT !== 'false',
  autoCommitInterval: parseInt(process.env.KAFKA_AUTO_COMMIT_INTERVAL || '5000', 10)
};