// /publisher/publisher.js
// IMPLEMENTACIÓN COMPLETA: FASES 1, 2 y 3

const mqtt = require('mqtt');
const config = require('../config');
const fs = require('fs');
const path = require('path');

// --- Configuración Básica ---
const CLOCK_DRIFT_RATE = parseFloat(process.env.CLOCK_DRIFT_RATE || '0');
const DEVICE_ID = process.env.DEVICE_ID || 'sensor-default';
const PROCESS_ID = parseInt(process.env.PROCESS_ID || '0');

// --- Configuración de Elección (Bully) ---
const MY_PRIORITY = parseInt(process.env.PROCESS_PRIORITY || '0');
let currentLeaderPriority = 100;
let isCoordinator = false;
let electionInProgress = false;
let lastHeartbeatTime = Date.now();
const HEARTBEAT_INTERVAL = 2000;
const LEADER_TIMEOUT = 5000;
const ELECTION_TIMEOUT = 3000;

// --- FASE 2: Configuración de Leases ---
const LEASE_DURATION = 5000; // 5 segundos
const LEASE_RENEWAL_INTERVAL = 2000; // Renovar cada 2 segundos
let myLeaseExpiration = 0;
let leaseRenewalTimer = null;
let lastSeenLeaseTime = 0;

// --- FASE 2: Quórum (3 de 5 nodos) ---
const QUORUM_SIZE = 3;
let electionVotes = new Map(); // Map<candidatePriority, Set<voterIds>>
let currentCandidatePriority = null;

// --- Estado Mutex (Cliente) ---
let sensorState = 'IDLE';
const CALIBRATION_INTERVAL_MS = 20000 + (Math.random() * 5000);
const CALIBRATION_DURATION_MS = 5000;

// --- Estado Mutex (Servidor/Coordinador) ---
let coord_isLockAvailable = true;
let coord_lockHolder = null;
let coord_waitingQueue = [];

// --- FASE 3: Write-Ahead Log (WAL) ---
const WAL_FILE = path.join(__dirname, 'wal.log');

// --- Sincronización Reloj ---
let lastRealTime = Date.now();
let lastSimulatedTime = Date.now();
let clockOffset = 0;
let lamportClock = 0;
const VECTOR_PROCESS_COUNT = 5; // 5 nodos ahora
let vectorClock = new Array(VECTOR_PROCESS_COUNT).fill(0);

// --- FASE 1: Control de sincronización Cristian Robusto ---
let pendingSync = null;
let lastSyncOk = false;

// --- Conexión MQTT ---
const statusTopic = config.topics.status(DEVICE_ID);
const brokerUrl = `mqtt://${config.broker.address}:${config.broker.port}`;
const client = mqtt.connect(brokerUrl, {
  clientId: `pub_${DEVICE_ID}_${Math.random().toString(16).slice(2, 5)}`,
  will: { topic: statusTopic, payload: JSON.stringify({ deviceId: DEVICE_ID, status: 'offline' }), qos: 1, retain: true }
});

// ============================================================================
//                            LÓGICA DEL CICLO DE VIDA
// ============================================================================

client.on('connect', () => {
  console.log(`[INFO] ${DEVICE_ID} (Prio: ${MY_PRIORITY}) conectado.`);

  // Suscripciones Básicas
  client.subscribe(config.topics.time_response(DEVICE_ID));
  client.subscribe(config.topics.mutex_grant(DEVICE_ID));

  // Suscripciones de Elección
  client.subscribe(config.topics.election.heartbeat);
  client.subscribe(config.topics.election.messages);
  client.subscribe(config.topics.election.coordinator);
  client.subscribe(config.topics.election.lease); // FASE 2
  client.subscribe(config.topics.election.votes); // FASE 2

  // Iniciar Ciclos
  setInterval(publishTelemetry, 5000);
  setInterval(syncClock, 30000);
  setTimeout(() => { setInterval(requestCalibration, CALIBRATION_INTERVAL_MS); }, 5000);
  setInterval(checkLeaderStatus, 1000);
  setInterval(sendHeartbeat, HEARTBEAT_INTERVAL);

  // Publicar estado online
  client.publish(statusTopic, JSON.stringify({ deviceId: DEVICE_ID, status: 'online' }), { retain: true });
});

client.on('message', (topic, message) => {
  try {
    const payload = JSON.parse(message.toString());

    // --- 1. MANEJO DE ELECCIÓN (Bully + Leases + Quórum) ---
    if (topic.startsWith('utp/sistemas_distribuidos/grupo1/election')) {
      handleElectionMessages(topic, payload);
      return;
    }

    // --- 2. SI SOY COORDINADOR: MANEJAR SOLICITUDES MUTEX ---
    if (isCoordinator) {
      if (topic === config.topics.mutex_request) {
        handleCoordRequest(payload.deviceId);
        return;
      }
      if (topic === config.topics.mutex_release) {
        handleCoordRelease(payload.deviceId);
        return;
      }
    }

    // --- 3. SI SOY CLIENTE: MANEJAR RESPUESTAS ---
    if (topic === config.topics.mutex_grant(DEVICE_ID)) {
      if (sensorState === 'REQUESTING') {
        console.log(`[MUTEX-CLIENT] Permiso recibido.`);
        sensorState = 'CALIBRATING';
        enterCriticalSection();
      }
    }

    // --- 4. FASE 1: CRISTIAN ROBUSTO CON RTT ---
    if (topic === config.topics.time_response(DEVICE_ID)) {
      handleCristianResponse(payload);
    }
  } catch (error) {
    console.error('[ERROR] Error procesando mensaje:', error);
  }
});

// ============================================================================
//                   FASE 1: CRISTIAN MEJORADO CON RTT
// ============================================================================

function syncClock() {
  const t0 = Date.now();
  const correlationId = `${DEVICE_ID}-${t0}`;
  pendingSync = { t0, correlationId };
  
  const payload = JSON.stringify({ 
    deviceId: DEVICE_ID, 
    t0,
    correlationId 
  });
  
  client.publish(config.topics.time_request, payload, { qos: 0 });
  console.log(`[SYNC] Solicitando sincronización... (corr: ${correlationId})`);
}

function handleCristianResponse(payload) {
  if (!pendingSync || payload.correlationId !== pendingSync.correlationId) {
    console.warn('[SYNC] Respuesta ignorada (correlación no coincide).');
    return;
  }

  const t1 = Date.now();
  const rtt = t1 - pendingSync.t0;

  console.log(`[SYNC] RTT medido: ${rtt}ms`);

  // --- FASE 1: VALIDACIÓN DE RTT ---
  if (rtt > 500) {
    console.warn(`[SYNC] ❌ RTT=${rtt}ms > 500ms. Sincronización RECHAZADA (inadecuada).`);
    lastSyncOk = false;
    pendingSync = null;
    return;
  }

  // Parsear tiempo del servidor
  const serverTime = Date.parse(payload.serverTime);
  if (Number.isNaN(serverTime)) {
    console.warn('[SYNC] ❌ Respuesta inválida (serverTime no parseado).');
    lastSyncOk = false;
    pendingSync = null;
    return;
  }

  // Calcular offset con compensación de RTT
  const correctedServerTime = serverTime + (rtt / 2);
  clockOffset = correctedServerTime - Date.now();
  lastSyncOk = true;
  pendingSync = null;

  console.log(`[SYNC] ✅ Sincronización exitosa. Offset: ${Math.round(clockOffset)}ms (RTT: ${rtt}ms)`);
}

// ============================================================================
//                   FASE 2: ALGORITMO DE ELECCIÓN CON LEASES Y QUÓRUM
// ============================================================================

function sendHeartbeat() {
  if (!isCoordinator) {
    client.publish(config.topics.election.heartbeat, JSON.stringify({ 
      type: 'PING', 
      fromPriority: MY_PRIORITY 
    }));
  }
}

function checkLeaderStatus() {
  // Si soy coordinador, verificar si mi lease está por expirar
  if (isCoordinator) {
    if (Date.now() >= myLeaseExpiration) {
      console.error(`[LEASE] ❌ Mi lease EXPIRÓ. Stepping down.`);
      stepDown();
    }
    return;
  }

  // Si NO soy coordinador, verificar si el líder renovó su lease
  if (Date.now() - lastSeenLeaseTime > LEASE_DURATION) {
    console.warn(`[LEASE] ⚠️  Líder no renovó lease en ${LEASE_DURATION}ms. Iniciando elección.`);
    startElection();
  }
}

function startElection() {
  if (electionInProgress) return;
  electionInProgress = true;
  lastHeartbeatTime = Date.now();
  
  console.log(`[BULLY] 🗳️  Convocando elección... (Mi prioridad: ${MY_PRIORITY})`);

  // Limpiar votos anteriores
  electionVotes.clear();
  currentCandidatePriority = MY_PRIORITY;

  // Enviar mensaje ELECTION
  client.publish(config.topics.election.messages, JSON.stringify({
    type: 'ELECTION',
    fromPriority: MY_PRIORITY,
    fromId: DEVICE_ID
  }));

  // Esperar respuestas ALIVE
  setTimeout(() => {
    if (electionInProgress) {
      // Si nadie superior respondió, intentar ganar con quórum
      attemptVictory();
    }
  }, ELECTION_TIMEOUT);
}

function attemptVictory() {
  console.log(`[BULLY] 🏆 Intentando victoria con quórum...`);
  
  // Votar por mí mismo
  if (!electionVotes.has(MY_PRIORITY)) {
    electionVotes.set(MY_PRIORITY, new Set());
  }
  electionVotes.get(MY_PRIORITY).add(DEVICE_ID);

  // Solicitar votos
  client.publish(config.topics.election.votes, JSON.stringify({
    type: 'REQUEST_VOTE',
    candidatePriority: MY_PRIORITY,
    candidateId: DEVICE_ID
  }));

  // Esperar votos (2 segundos)
  setTimeout(() => {
    const myVotes = electionVotes.get(MY_PRIORITY) || new Set();
    const voteCount = myVotes.size;

    console.log(`[QUORUM] Votos recibidos: ${voteCount}/${QUORUM_SIZE} necesarios`);

    if (voteCount >= QUORUM_SIZE) {
      console.log(`[QUORUM] ✅ QUÓRUM ALCANZADO (${voteCount} votos).`);
      declareVictory();
    } else {
      console.warn(`[QUORUM] ❌ Sin quórum (${voteCount}/${QUORUM_SIZE}). Modo CANDIDATE.`);
      electionInProgress = false;
      // Volver a intentar elección en unos segundos
      setTimeout(() => startElection(), 3000);
    }
  }, 2000);
}

function handleElectionMessages(topic, payload) {
  // A. HEARTBEATS
  if (topic === config.topics.election.heartbeat) {
    if (payload.type === 'PONG' && payload.fromPriority > MY_PRIORITY) {
      lastHeartbeatTime = Date.now();
    }
    return;
  }

  // B. LEASES (FASE 2)
  if (topic === config.topics.election.lease) {
    if (payload.type === 'RENEW' && payload.leaderPriority >= MY_PRIORITY) {
      lastSeenLeaseTime = Date.now();
      console.log(`[LEASE] ✅ Lease renovado por líder (Prio: ${payload.leaderPriority})`);
      
      // Si veo un lease de alguien con igual o mayor prioridad, cancelar elección
      if (electionInProgress && payload.leaderPriority >= MY_PRIORITY) {
        console.log(`[LEASE] Cancelando elección (hay líder válido).`);
        electionInProgress = false;
      }
    }
    return;
  }

  // C. VOTOS (FASE 2)
  if (topic === config.topics.election.votes) {
    if (payload.type === 'REQUEST_VOTE') {
      // Solo votar si el candidato tiene prioridad mayor o igual
      if (payload.candidatePriority >= MY_PRIORITY && !isCoordinator) {
        console.log(`[VOTE] ✅ Votando por ${payload.candidateId} (Prio: ${payload.candidatePriority})`);
        client.publish(config.topics.election.votes, JSON.stringify({
          type: 'VOTE',
          candidatePriority: payload.candidatePriority,
          candidateId: payload.candidateId,
          voterId: DEVICE_ID
        }));
      }
    } else if (payload.type === 'VOTE' && payload.candidateId === DEVICE_ID) {
      // Recibí un voto para mí
      if (!electionVotes.has(MY_PRIORITY)) {
        electionVotes.set(MY_PRIORITY, new Set());
      }
      electionVotes.get(MY_PRIORITY).add(payload.voterId);
      console.log(`[VOTE] 📥 Voto recibido de ${payload.voterId}. Total: ${electionVotes.get(MY_PRIORITY).size}`);
    }
    return;
  }

  // D. MENSAJES DE ELECCIÓN
  if (topic === config.topics.election.messages) {
    if (payload.type === 'ELECTION' && payload.fromPriority < MY_PRIORITY) {
      console.log(`[BULLY] Recibida elección de inferior (${payload.fromPriority}). Enviando ALIVE.`);
      client.publish(config.topics.election.messages, JSON.stringify({
        type: 'ALIVE',
        toPriority: payload.fromPriority,
        fromPriority: MY_PRIORITY,
        fromId: DEVICE_ID
      }));
      startElection();
    } else if (payload.type === 'ALIVE' && payload.fromPriority > MY_PRIORITY) {
      console.log(`[BULLY] Recibido ALIVE de superior (${payload.fromPriority}). Me retiro.`);
      electionInProgress = false;
    }
    return;
  }

  // E. ANUNCIO DE COORDINADOR
  if (topic === config.topics.election.coordinator) {
    console.log(`[BULLY] 👑 Nuevo Coordinador: ${payload.coordinatorId} (Prio: ${payload.priority})`);
    currentLeaderPriority = payload.priority;
    lastHeartbeatTime = Date.now();
    lastSeenLeaseTime = Date.now();
    electionInProgress = false;

    if (payload.priority === MY_PRIORITY && payload.coordinatorId === DEVICE_ID) {
      becomeCoordinator();
    } else {
      if (isCoordinator) {
        console.log(`[ROLE] ⚠️  Detectado líder con mayor prioridad. Stepping down.`);
        stepDown();
      }
    }
  }
}

function declareVictory() {
  console.log(`[BULLY] 🎉 VICTORIA DECLARADA. Soy el nuevo coordinador.`);
  const msg = JSON.stringify({ 
    type: 'VICTORY', 
    coordinatorId: DEVICE_ID, 
    priority: MY_PRIORITY 
  });
  client.publish(config.topics.election.coordinator, msg, { retain: true });
  becomeCoordinator();
}

function becomeCoordinator() {
  if (isCoordinator) return;
  isCoordinator = true;
  electionInProgress = false;
  
  console.log(`[ROLE] *** ASCENDIDO A COORDINADOR DE BLOQUEO ***`);

  // FASE 3: Recuperar estado desde WAL
  recoverFromWAL();

  // Suscribirse a tópicos de mutex
  client.subscribe(config.topics.mutex_request, { qos: 1 });
  client.subscribe(config.topics.mutex_release, { qos: 1 });

  // FASE 2: Iniciar renovación de lease
  myLeaseExpiration = Date.now() + LEASE_DURATION;
  renewLease();
  leaseRenewalTimer = setInterval(renewLease, LEASE_RENEWAL_INTERVAL);

  publishCoordStatus();
}

function stepDown() {
  if (!isCoordinator) return;
  
  console.log(`[ROLE] ⬇️  Stepping down como coordinador.`);
  isCoordinator = false;
  
  // Detener renovación de lease
  if (leaseRenewalTimer) {
    clearInterval(leaseRenewalTimer);
    leaseRenewalTimer = null;
  }

  // Desuscribirse de tópicos de mutex
  client.unsubscribe(config.topics.mutex_request);
  client.unsubscribe(config.topics.mutex_release);

  // Limpiar estado
  coord_isLockAvailable = true;
  coord_lockHolder = null;
  coord_waitingQueue = [];
}

function renewLease() {
  if (!isCoordinator) return;
  
  myLeaseExpiration = Date.now() + LEASE_DURATION;
  
  client.publish(config.topics.election.lease, JSON.stringify({
    type: 'RENEW',
    leaderPriority: MY_PRIORITY,
    leaderId: DEVICE_ID,
    expiresAt: myLeaseExpiration
  }), { retain: true, qos: 1 });

  console.log(`[LEASE] 🔄 Lease renovado. Expira en ${LEASE_DURATION}ms.`);
}

// ============================================================================
//                   FASE 3: WRITE-AHEAD LOG (WAL)
// ============================================================================

function writeToWAL(operation, data) {
  try {
    const entry = JSON.stringify({ 
      timestamp: Date.now(), 
      operation, 
      data 
    }) + '\n';
    fs.appendFileSync(WAL_FILE, entry, 'utf8');
    console.log(`[WAL] ✍️  Escrito: ${operation} - ${JSON.stringify(data)}`);
  } catch (error) {
    console.error('[WAL] ❌ Error escribiendo WAL:', error);
  }
}

function recoverFromWAL() {
  if (!fs.existsSync(WAL_FILE)) {
    console.log('[WAL] No hay WAL previo. Iniciando con estado limpio.');
    return;
  }

  try {
    const content = fs.readFileSync(WAL_FILE, 'utf8');
    const lines = content.trim().split('\n').filter(l => l.length > 0);

    if (lines.length === 0) {
      console.log('[WAL] WAL vacío.');
      return;
    }

    console.log(`[WAL] 📖 Recuperando ${lines.length} eventos...`);

    const recoveredQueue = [];

    lines.forEach(line => {
      try {
        const entry = JSON.parse(line);
        if (entry.operation === 'ENQUEUE' && entry.data.deviceId) {
          recoveredQueue.push(entry.data.deviceId);
        }
      } catch (e) {
        console.warn('[WAL] Línea corrupta ignorada:', line);
      }
    });

    coord_waitingQueue = recoveredQueue;
    console.log(`[RECOVERY] ✅ Restored queue: [${coord_waitingQueue.join(', ')}]`);

    // Limpiar WAL después de recuperar
    fs.writeFileSync(WAL_FILE, '', 'utf8');

  } catch (error) {
    console.error('[WAL] ❌ Error leyendo WAL:', error);
  }
}

// ============================================================================
//                   LÓGICA DE SERVIDOR MUTEX (con WAL)
// ============================================================================

function handleCoordRequest(requesterId) {
  console.log(`[COORD] Procesando solicitud de: ${requesterId}`);
  
  if (coord_isLockAvailable) {
    grantCoordLock(requesterId);
  } else {
    if (!coord_waitingQueue.includes(requesterId) && coord_lockHolder !== requesterId) {
      coord_waitingQueue.push(requesterId);
      
      // FASE 3: Registrar en WAL
      writeToWAL('ENQUEUE', { deviceId: requesterId });
    }
  }
  publishCoordStatus();
}

function handleCoordRelease(requesterId) {
  if (coord_lockHolder === requesterId) {
    console.log(`[COORD] Liberado por: ${requesterId}`);
    coord_lockHolder = null;
    coord_isLockAvailable = true;
    
    // FASE 3: Registrar en WAL
    writeToWAL('RELEASE', { deviceId: requesterId });

    if (coord_waitingQueue.length > 0) {
      const next = coord_waitingQueue.shift();
      
      // FASE 3: Registrar en WAL
      writeToWAL('DEQUEUE', { deviceId: next });
      
      grantCoordLock(next);
    }
  }
  publishCoordStatus();
}

function grantCoordLock(requesterId) {
  coord_isLockAvailable = false;
  coord_lockHolder = requesterId;
  
  // FASE 3: Registrar en WAL
  writeToWAL('GRANT', { deviceId: requesterId });
  
  client.publish(config.topics.mutex_grant(requesterId), JSON.stringify({ 
    status: 'granted' 
  }), { qos: 1 });
}

function publishCoordStatus() {
  client.publish(config.topics.mutex_status, JSON.stringify({
    isAvailable: coord_isLockAvailable,
    holder: coord_lockHolder,
    queue: coord_waitingQueue
  }), { retain: true });
}

// ============================================================================
//                            FUNCIONES AUXILIARES
// ============================================================================

function getSimulatedTime() {
  const now = Date.now();
  const realElapsed = now - lastRealTime;
  const simulatedElapsed = realElapsed + (realElapsed * CLOCK_DRIFT_RATE / 1000);
  lastSimulatedTime = lastSimulatedTime + simulatedElapsed;
  lastRealTime = now;
  return new Date(Math.floor(lastSimulatedTime));
}

function requestCalibration() {
  if (sensorState === 'IDLE' && !isCoordinator) {
    console.log(`[MUTEX-CLIENT] Solicitando recurso...`);
    sensorState = 'REQUESTING';
    client.publish(config.topics.mutex_request, JSON.stringify({ 
      deviceId: DEVICE_ID 
    }), { qos: 1 });
  }
}

function enterCriticalSection() {
  console.log(`[MUTEX-CLIENT] 🔒 En sección crítica (calibrando)...`);
  setTimeout(() => {
    console.log(`[MUTEX-CLIENT] ✅ Calibración completada.`);
    releaseLock();
  }, CALIBRATION_DURATION_MS);
}

function releaseLock() {
  sensorState = 'IDLE';
  client.publish(config.topics.mutex_release, JSON.stringify({ 
    deviceId: DEVICE_ID 
  }), { qos: 1 });
}

function publishTelemetry() {
  lamportClock++;
  vectorClock[PROCESS_ID]++;
  const correctedTime = new Date(getSimulatedTime().getTime() + clockOffset);

  const telemetryData = {
    deviceId: DEVICE_ID,
    temperatura: (Math.random() * 30).toFixed(2),
    humedad: (Math.random() * 100).toFixed(2),
    timestamp: correctedTime.toISOString(),
    timestamp_simulado: getSimulatedTime().toISOString(),
    clock_offset: clockOffset.toFixed(0),
    lamport_ts: lamportClock,
    vector_clock: [...vectorClock],
    sensor_state: isCoordinator ? 'COORDINATOR' : sensorState
  };
  
  client.publish(config.topics.telemetry(DEVICE_ID), JSON.stringify(telemetryData));
} 