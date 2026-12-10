const MAX_SLOT_PARKIR = 10;
const RECONNECT_DELAY_MS = 3000;
const MAX_LOG_ITEMS = 30;

// Elemen DOM
const connectionBadge = document.getElementById('connectionBadge');
const statusText = document.getElementById('statusText');
const carCountValue = document.getElementById('carCountValue');
const capacityState = document.getElementById('capacityState');
const bayGrid = document.getElementById('bayGrid');
const qosStatusText = document.getElementById('qosStatusText');
const lastPacketText = document.getElementById('lastPacketText');

const configForm = document.getElementById('configForm');
const sensorIdInput = document.getElementById('sensorIdInput');
const passkeyInput = document.getElementById('passkeyInput');
const modeSelect = document.getElementById('modeSelect');
const connectBtn = document.getElementById('connectBtn');
const disconnectBtn = document.getElementById('disconnectBtn');
const clearLogBtn = document.getElementById('clearLogBtn');
const logList = document.getElementById('logList');

// State aplikasi & QoS 2
let socket = null;
let manualDisconnect = false;
let reconnectTimer = null;

let activeSensorId = '';
let activePasskey = '';
let activeMode = 'qos2';

let totalMobil = 0;
let lastCommittedPacketId = 0;
let pendingPacketId = 0;
let pendingCarCount = 0;
let logs = [];

// Muat konfigurasi tersimpan dari localStorage browser
function loadSavedConfig() {
  const savedId = localStorage.getItem('iotku_sensor_id') || '';
  const savedKey = localStorage.getItem('iotku_passkey') || '';
  const savedMode = localStorage.getItem('iotku_mode') || 'qos2';

  sensorIdInput.value = savedId;
  passkeyInput.value = savedKey;
  modeSelect.value = savedMode;
}

function saveConfig(id, key, mode) {
  localStorage.setItem('iotku_sensor_id', id);
  localStorage.setItem('iotku_passkey', key);
  localStorage.setItem('iotku_mode', mode);
}

// Render 10 slot parkir
function renderBayGrid() {
  const isFull = totalMobil >= MAX_SLOT_PARKIR;
  bayGrid.innerHTML = '';

  for (let i = 1; i <= MAX_SLOT_PARKIR; i++) {
    const occupied = i <= totalMobil;
    const slotEl = document.createElement('div');
    slotEl.className = 'bay-slot';
    if (occupied) {
      slotEl.classList.add('is-occupied');
      if (isFull) slotEl.classList.add('is-full-occupied');
    }

    const numEl = document.createElement('span');
    numEl.className = 'bay-number';
    numEl.textContent = String(i).padStart(2, '0');

    const stateEl = document.createElement('span');
    stateEl.className = 'bay-state';
    stateEl.textContent = occupied ? 'Terisi' : 'Kosong';

    slotEl.appendChild(numEl);
    slotEl.appendChild(stateEl);
    bayGrid.appendChild(slotEl);
  }
}

// Perbarui ringkasan kapasitas
function renderOccupancy() {
  const clamped = Math.max(0, Math.min(MAX_SLOT_PARKIR, totalMobil));
  carCountValue.textContent = String(clamped);

  if (clamped >= MAX_SLOT_PARKIR) {
    capacityState.textContent = 'Parkir penuh';
    capacityState.classList.add('is-full');
  } else {
    const sisa = MAX_SLOT_PARKIR - clamped;
    capacityState.textContent = `Tersedia ${sisa} slot`;
    capacityState.classList.remove('is-full');
  }

  renderBayGrid();
}

function setConnectionUI(state) {
  connectionBadge.classList.remove('is-online', 'is-connecting');

  if (state === 'online') {
    connectionBadge.classList.add('is-online');
    statusText.textContent = 'Terhubung';
    connectBtn.disabled = true;
    disconnectBtn.disabled = false;
  } else if (state === 'connecting') {
    connectionBadge.classList.add('is-connecting');
    statusText.textContent = 'Menghubungkan';
    connectBtn.disabled = true;
    disconnectBtn.disabled = false;
  } else {
    statusText.textContent = 'Terputus';
    connectBtn.disabled = false;
    disconnectBtn.disabled = true;
  }
}

function addLog(message) {
  const now = new Date();
  const timeStr = now.toLocaleTimeString('id-ID', { hour12: false });
  logs.unshift({ message, timeStr });
  if (logs.length > MAX_LOG_ITEMS) logs.pop();

  logList.innerHTML = '';
  for (const item of logs) {
    const li = document.createElement('li');
    li.className = 'log-item';

    const msgSpan = document.createElement('span');
    msgSpan.className = 'log-msg';
    msgSpan.textContent = item.message;

    const timeSpan = document.createElement('span');
    timeSpan.className = 'log-time';
    timeSpan.textContent = item.timeStr;

    li.appendChild(msgSpan);
    li.appendChild(timeSpan);
    logList.appendChild(li);
  }
}

function sendRaw(text) {
  if (socket && socket.readyState === WebSocket.OPEN) {
    socket.send(text);
  }
}

// Proses payload JSON dari iotku.org
function handleBrokerMessage(rawData) {
  let doc;
  try {
    doc = JSON.parse(rawData);
  } catch {
    return;
  }

  if (typeof doc.success === 'boolean') return;
  if (typeof doc.idsensor !== 'string' || typeof doc.nilai !== 'string') return;
  if (doc.idsensor !== activeSensorId) return;

  const nilai = doc.nilai;

  // Abaikan echo balasan Subscriber sendiri
  if (nilai.startsWith('S#')) return;

  // 1. Terima PUBLISH dari Publisher: P#DATA#<packetId>#<carCount>
  if (nilai.startsWith('P#DATA#')) {
    const parts = nilai.split('#');
    if (parts.length < 4) return;

    const packetId = Number.parseInt(parts[2], 10);
    const carCount = Number.parseInt(parts[3], 10);
    if (Number.isNaN(packetId) || Number.isNaN(carCount)) return;

    if (packetId !== lastCommittedPacketId && packetId !== pendingPacketId) {
      pendingPacketId = packetId;
      pendingCarCount = carCount;
      qosStatusText.textContent = `PUBREC #${packetId}`;
      lastPacketText.textContent = `#${packetId}`;
      addLog(`RX PUBLISH ID#${packetId} (mobil: ${carCount})`);
    } else {
      addLog(`RX duplikat PUBLISH ID#${packetId}`);
    }

    if (activeMode === 'qos2') {
      sendRaw(`S#REC#${packetId}`);
      addLog(`TX PUBREC #${packetId}`);
    }
    return;
  }

  // 2. Terima PUBREL dari Publisher: P#REL#<packetId>
  if (nilai.startsWith('P#REL#')) {
    const packetId = Number.parseInt(nilai.slice(6), 10);
    if (Number.isNaN(packetId)) return;

    if (packetId === pendingPacketId) {
      totalMobil = pendingCarCount;
      lastCommittedPacketId = pendingPacketId;
      pendingPacketId = 0;
      qosStatusText.textContent = `PUBCOMP #${packetId}`;
      renderOccupancy();
      addLog(`Commit slot: ${totalMobil}/${MAX_SLOT_PARKIR} (ID#${packetId})`);
    } else {
      addLog(`RX duplikat PUBREL ID#${packetId}`);
    }

    if (activeMode === 'qos2') {
      sendRaw(`S#COMP#${packetId}`);
      addLog(`TX PUBCOMP #${packetId}`);
    }
  }
}

function connectWebSocket() {
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }

  if (socket) {
    socket.onclose = null;
    socket.close();
  }

  manualDisconnect = false;
  setConnectionUI('connecting');
  qosStatusText.textContent = 'Menghubungkan...';

  const url = `wss://iotku.org/?idsensor=${encodeURIComponent(activeSensorId)}&passkey=${encodeURIComponent(activePasskey)}&is_device=0`;
  socket = new WebSocket(url);

  socket.onopen = () => {
    setConnectionUI('online');
    qosStatusText.textContent = activeMode === 'qos2' ? 'Siap (QoS 2)' : 'Siap (Monitor)';
    addLog(`Terhubung ke sensor ${activeSensorId}`);
  };

  socket.onmessage = (event) => {
    handleBrokerMessage(event.data);
  };

  socket.onerror = () => {
    addLog('Kesalahan koneksi WebSocket');
  };

  socket.onclose = () => {
    setConnectionUI('offline');
    if (!manualDisconnect) {
      qosStatusText.textContent = 'Menunggu sambung ulang...';
      reconnectTimer = setTimeout(connectWebSocket, RECONNECT_DELAY_MS);
    } else {
      qosStatusText.textContent = 'Terputus';
      addLog('Koneksi diputus');
    }
  };
}

// Event listener form & tombol
configForm.addEventListener('submit', (e) => {
  e.preventDefault();
  const id = sensorIdInput.value.trim();
  const key = passkeyInput.value.trim();
  const mode = modeSelect.value;

  if (!id || !key) return;

  activeSensorId = id;
  activePasskey = key;
  activeMode = mode;

  saveConfig(id, key, mode);
  connectWebSocket();
});

modeSelect.addEventListener('change', () => {
  activeMode = modeSelect.value;
  localStorage.setItem('iotku_mode', activeMode);
  if (socket && socket.readyState === WebSocket.OPEN) {
    qosStatusText.textContent = activeMode === 'qos2' ? 'Siap (QoS 2)' : 'Siap (Monitor)';
  }
});

disconnectBtn.addEventListener('click', () => {
  manualDisconnect = true;
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  if (socket) socket.close();
  setConnectionUI('offline');
});

clearLogBtn.addEventListener('click', () => {
  logs = [];
  logList.innerHTML = '<li class="log-empty">Belum ada pesan diterima</li>';
});

// Inisialisasi awal
loadSavedConfig();
renderOccupancy();
