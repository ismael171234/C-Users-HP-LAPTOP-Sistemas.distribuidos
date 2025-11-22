// /subscriber/persistence-subscriber.js

const mqtt = require('mqtt');
const { InfluxDB, Point } = require('@influxdata/influxdb-client');
const config = require('../config');

// --- Configuración InfluxDB ---
const influxUrl = process.env.INFLUXDB_URL || 'http://localhost:8086';
const influxToken = process.env.INFLUXDB_TOKEN || 'mySuperSecretToken123!';
const influxOrg = process.env.INFLUXDB_ORG || 'utp';
const influxBucket = process.env.INFLUXDB_BUCKET || 'sensors';

// --- Configuración MQTT ---
const brokerUrl = `mqtt://${config.broker.address}:${config.broker.port}`;
const topic = config.topics.telemetry('+');
const clientId = `persistence_sub_${Math.random().toString(16).slice(2, 8)}`;

// --- Configuración Reloj Vectorial ---
const VECTOR_PROCESS_COUNT = 5; // Ahora son 5 nodos
const PROCESS_ID = parseInt(process.env.PROCESS_ID || '5'); // ID del subscriber
let vectorClock = new Array(VECTOR_PROCESS_COUNT).fill(0);

// --- Reloj Lógico de Lamport ---
let lamportClock = 0;
let lastSeenLamport = 0; // Para la excepción de FASE 1

// --- FASE 1: Umbral de diferencia temporal (2 segundos) ---
const TEMPORAL_THRESHOLD_MS = 2000;

// --- Inicialización Clientes ---
console.log('[INFO] Iniciando Suscriptor de Persistencia...');

const influxDB = new InfluxDB({ url: influxUrl, token: influxToken });
const writeApi = influxDB.getWriteApi(influxOrg, influxBucket, 'ns');
console.log(`[INFO] Conectado a InfluxDB: ${influxUrl}, Org: ${influxOrg}, Bucket: ${influxBucket}`);

const mqttClient = mqtt.connect(brokerUrl, { clientId });

mqttClient.on('connect', () => {
  console.log(`[INFO] Conectado al broker MQTT en ${brokerUrl}`);
  mqttClient.subscribe(topic, { qos: 1 }, (err) => {
    if (!err) {
      console.log(`[INFO] Suscrito a telemetría en: ${topic}`);
    } else {
      console.error('[ERROR] Error al suscribirse a MQTT:', err);
    }
  });
});

mqttClient.on('error', (error) => {
  console.error('[ERROR] Error de conexión MQTT:', error);
});

// --- Procesamiento de Mensajes con FASE 1: Defensa Temporal ---
mqttClient.on('message', (receivedTopic, message) => {
  lamportClock++;
  vectorClock[PROCESS_ID]++;

  console.log(`\n[MSG] Mensaje recibido en [${receivedTopic}]`);
  
  try {
    const data = JSON.parse(message.toString());
    const deviceId = data.deviceId;

    // --- Validación básica ---
    if (!deviceId || data.temperatura === undefined || data.humedad === undefined) {
      console.warn('[WARN] Mensaje incompleto recibido, ignorando:', data);
      return;
    }

    // --- FASE 1: BARRERA DE ENTRADA TEMPORAL ---
    const messageTimestamp = new Date(data.timestamp);
    const localTime = new Date();
    const timeDiff = Math.abs(messageTimestamp.getTime() - localTime.getTime());

    console.log(`[TEMPORAL-CHECK] Diff: ${timeDiff}ms | Threshold: ${TEMPORAL_THRESHOLD_MS}ms`);

    // Si la diferencia es mayor a 2 segundos
    if (timeDiff > TEMPORAL_THRESHOLD_MS) {
      const receivedLamportTS = data.lamport_ts || 0;
      const receivedVectorClock = data.vector_clock || new Array(VECTOR_PROCESS_COUNT).fill(0);

      // --- EXCEPCIÓN: Reloj Lógico Mayor + Vector Clock Consistente ---
      const lamportIsGreater = receivedLamportTS > lastSeenLamport;
      const vectorIsConsistent = isVectorClockConsistent(receivedVectorClock, vectorClock);

      if (lamportIsGreater && vectorIsConsistent) {
        console.warn(`[TEMPORAL-EXCEPTION] Aceptando mensaje con Lamport mayor (${receivedLamportTS} > ${lastSeenLamport}) y vector consistente.`);
        console.warn(`[TEMPORAL-EXCEPTION] Forzando timestamp a hora local.`);
        
        // Forzar timestamp local
        data.timestamp = localTime.toISOString();
        data.timestamp_original = messageTimestamp.toISOString();
      } else {
        // RECHAZAR el mensaje
        console.error(`[TEMPORAL-REJECT] ❌ Rejected future packet from ${deviceId}`);
        console.error(`[TEMPORAL-REJECT] Timestamp: ${data.timestamp} | Diff: ${timeDiff}ms`);
        console.error(`[TEMPORAL-REJECT] Lamport: ${receivedLamportTS} (last: ${lastSeenLamport}) | Vector consistent: ${vectorIsConsistent}`);
        return; // NO GUARDAR
      }
    }

    // --- Actualización de Relojes Lógicos ---
    const receivedLamportTS = data.lamport_ts || 0;
    lamportClock = Math.max(lamportClock, receivedLamportTS);
    lastSeenLamport = Math.max(lastSeenLamport, receivedLamportTS);
    
    console.log(`[LAMPORT] Reloj local actualizado a: ${lamportClock} (recibido: ${receivedLamportTS})`);

    const receivedVectorClock = data.vector_clock || new Array(VECTOR_PROCESS_COUNT).fill(0);
    for (let i = 0; i < VECTOR_PROCESS_COUNT; i++) {
      vectorClock[i] = Math.max(vectorClock[i], receivedVectorClock[i] || 0);
    }
    console.log(`[VECTOR] Reloj local actualizado a: [${vectorClock.join(',')}]`);

    // --- Guardar en InfluxDB ---
    const point = new Point('sensor_data')
      .tag('device_id', deviceId)
      .floatField('temperature', parseFloat(data.temperatura))
      .floatField('humidity', parseFloat(data.humedad))
      .intField('lamport_ts_sensor', receivedLamportTS)
      .tag('lamport_ts_persistence', lamportClock.toString())
      .tag('vector_clock_sensor', JSON.stringify(receivedVectorClock))
      .tag('vector_clock_persistence', JSON.stringify(vectorClock))
      .timestamp(new Date(data.timestamp));

    if (data.timestamp_original) {
      point.tag('timestamp_original', data.timestamp_original);
    }

    console.log(`[DB] ✅ Preparando punto para InfluxDB: ${deviceId}`);

    writeApi.writePoint(point);
    
    writeApi.flush()
      .then(() => {
        console.log('[DB] ✅ Punto escrito exitosamente en InfluxDB.');
      })
      .catch(error => {
        console.error('[ERROR] Error al escribir en InfluxDB:', error);
      });

  } catch (error) {
    console.error('[ERROR] Error al procesar mensaje MQTT:', error);
  }
});

// --- FASE 1: Función para verificar consistencia de Vector Clock ---
function isVectorClockConsistent(receivedVC, localVC) {
  // Un vector clock es consistente si no hay "saltos imposibles"
  // Es decir, cada componente del vector recibido no debe ser mucho mayor que el local
  // Permitimos una diferencia razonable (ej: +10)
  const MAX_ALLOWED_DRIFT = 10;
  
  for (let i = 0; i < VECTOR_PROCESS_COUNT; i++) {
    const recv = receivedVC[i] || 0;
    const local = localVC[i] || 0;
    
    if (recv > local + MAX_ALLOWED_DRIFT) {
      console.warn(`[VECTOR-CHECK] Inconsistencia detectada en posición ${i}: recv=${recv}, local=${local}`);
      return false;
    }
  }
  
  return true;
}

// --- Manejo de Cierre Limpio ---
process.on('SIGINT', async () => {
  console.log('\n[INFO] Cerrando conexiones...');
  mqttClient.end();
  try {
    await writeApi.close();
    console.log('[INFO] Conexión InfluxDB cerrada.');
  } catch (e) {
    console.error('[ERROR] Error cerrando InfluxDB:', e);
  }
  process.exit(0);
});