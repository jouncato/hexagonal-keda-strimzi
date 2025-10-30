// src/infrastructure/config/api.js
/**
 * Configuración para la conexión a la API de OpenSky
 * Con parámetros ajustados para respetar límites de tasa
 */
export const openSkyConfig = {
  baseUrl: process.env.OPENSKY_API_URL || 'https://opensky-network.org/api',
  username: process.env.OPENSKY_USERNAME || '',
  password: process.env.OPENSKY_PASSWORD || '',
  // Intervalo recomendado para respetar límites de API:
  // - Anónimo: mínimo 10 segundos entre solicitudes
  // - Autenticado: mínimo 5 segundos entre solicitudes
  requestInterval: parseInt(process.env.OPENSKY_REQUEST_INTERVAL || '60000', 10), // 60 segundos por defecto
  maxRetries: parseInt(process.env.OPENSKY_MAX_RETRIES || '3', 10),
  timeout: parseInt(process.env.OPENSKY_TIMEOUT || '10000', 10), // 10 segundos timeout
  // Límites regionales opcionales para reducir la cantidad de datos
  // Si se definen, se aplican estas restricciones geográficas
  bounds: {
    enabled: process.env.OPENSKY_BOUNDS_ENABLED === 'true',
    lamin: parseFloat(process.env.OPENSKY_BOUNDS_LAMIN || '-90'),  // Latitud mínima
    lomin: parseFloat(process.env.OPENSKY_BOUNDS_LOMIN || '-180'), // Longitud mínima
    lamax: parseFloat(process.env.OPENSKY_BOUNDS_LAMAX || '90'),   // Latitud máxima
    lomax: parseFloat(process.env.OPENSKY_BOUNDS_LOMAX || '180')   // Longitud máxima
  }
};