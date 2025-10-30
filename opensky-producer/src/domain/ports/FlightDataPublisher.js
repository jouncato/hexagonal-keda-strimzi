// src/domain/ports/FlightDataPublisher.js
/**
 * Puerto para la publicación de datos de vuelos
 * Define el contrato que deben implementar los adaptadores
 * que publican datos de vuelos
 */
export class FlightDataPublisher {
    /**
     * Publica un mensaje con datos de vuelo en un canal
     * @param {string} topic - Tópico o canal donde publicar
     * @param {Object} message - Mensaje a publicar
     * @returns {Promise<void>}
     */
    async publish(topic, message) {
      throw new Error('FlightDataPublisher.publish debe ser implementado');
    }
  
    /**
     * Conecta con el sistema de mensajería
     * @returns {Promise<void>}
     */
    async connect() {
      throw new Error('FlightDataPublisher.connect debe ser implementado');
    }
  
    /**
     * Desconecta del sistema de mensajería
     * @returns {Promise<void>}
     */
    async disconnect() {
      throw new Error('FlightDataPublisher.disconnect debe ser implementado');
    }
  }