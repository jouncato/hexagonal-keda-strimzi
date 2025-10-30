/**
 * Entidad que representa el estado de un vuelo
 * Compatible con los datos publicados por el productor
 */
export class FlightState {
    constructor({
      icao24,
      callsign,
      origin_country,
      time_position,
      last_contact,
      longitude,
      latitude,
      baro_altitude,
      on_ground,
      velocity,
      true_track,
      vertical_rate,
      sensors,
      geo_altitude,
      squawk,
      spi,
      position_source,
      category,
      processed_at,
      received_at = Date.now()
    }) {
      this.icao24 = icao24;
      this.callsign = callsign;
      this.originCountry = origin_country;
      this.timePosition = time_position;
      this.lastContact = last_contact;
      this.longitude = longitude;
      this.latitude = latitude;
      this.baroAltitude = baro_altitude;
      this.onGround = on_ground;
      this.velocity = velocity;
      this.trueTrack = true_track;
      this.verticalRate = vertical_rate;
      this.sensors = sensors;
      this.geoAltitude = geo_altitude;
      this.squawk = squawk;
      this.spi = spi;
      this.positionSource = position_source;
      this.category = category;
      this.processedAt = processed_at;
      this.receivedAt = received_at;
      
      // Calculamos el tiempo de latencia entre productor y consumidor
      this.latencyMs = processed_at ? received_at - processed_at : null;
    }
  
    /**
     * Crea una instancia de FlightState a partir de un mensaje JSON
     * @param {string} jsonString - Mensaje JSON del productor
     * @returns {FlightState}
     */
    static fromJSON(jsonString) {
      try {
        const data = JSON.parse(jsonString);
        return new FlightState({
          ...data,
          received_at: Date.now()
        });
      } catch (error) {
        throw new Error(`Error al deserializar estado de vuelo: ${error.message}`);
      }
    }
  
    /**
     * Obtiene un resumen del estado del vuelo
     * @returns {Object} - Resumen con información principal
     */
    getSummary() {
      return {
        icao24: this.icao24,
        callsign: this.callsign?.trim(),
        country: this.originCountry,
        position: {
          lat: this.latitude,
          lon: this.longitude,
          altitude: this.geoAltitude || this.baroAltitude
        },
        speed: this.velocity,
        onGround: this.onGround,
        latencyMs: this.latencyMs
      };
    }
  }