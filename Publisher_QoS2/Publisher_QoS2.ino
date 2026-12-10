#include <WiFi.h>
#include <WebSocketsClient.h>
#include <ArduinoJson.h>
#include <WiFiManager.h>
#include <ESP32Servo.h>
#include "secrets.h"

// ================== KONFIGURASI PIN (SESUAIKAN SENDIRI) ==================
#define TRIG_PIN 5
#define ECHO_PIN 18
#define SERVO_PIN 13
#define BTN_KELUAR_PIN 4                    // Push button mobil keluar (GPIO 4 ke GND, INPUT_PULLUP)

// ================== KONFIGURASI SENSOR, PARKIR & GERBANG ==================
const unsigned long MAX_SLOT_PARKIR = 10;   // Kapasitas maksimal slot parkir
const float JARAK_DETEKSI_CM = 15.0;        // Jarak kendaraan terdeteksi (cm)
const float JARAK_HYSTERESIS_CM = 20.0;     // Jarak kendaraan dianggap sudah lewat
const uint8_t DEBOUNCE_COUNT = 3;           // Jumlah pembacaan berturut-turut untuk validasi
const unsigned long BUKA_MINIMAL_MS = 1500; // Waktu minimal gerbang terbuka (ms)
const unsigned long JEDA_SETELAH_KELUAR_MS = 3000; // Jeda 3 detik setelah mobil keluar sebelum deteksi masuk aktif lagi
const unsigned long SENSOR_INTERVAL_MS = 100;

const int SERVO_TUTUP = 0;                  // Sudut servo saat gerbang tertutup
const int SERVO_BUKA  = 90;                 // Sudut servo saat gerbang terbuka

// ================== KONFIGURASI BROKER IOTKU.ORG ==================
const char* websocket_host = "iotku.org";
const uint16_t websocket_port = 443;
const char* sensorId = SECRET_SENSOR_ID;    // Diambil dari secrets.h
String passwd = SECRET_PASSKEY;             // Diambil dari secrets.h

WiFiManager wifiManager;
WebSocketsClient webSocket;
Servo gateServo;

// ================== STATE GERBANG & KENDARAAN ==================
enum GateState {
  GATE_CLOSED,          // Gerbang tertutup, menunggu mobil masuk atau tombol keluar
  GATE_OPEN,            // Gerbang terbuka untuk mobil masuk
  GATE_EXIT_WAIT_CAR,   // Gerbang terbuka oleh tombol keluar, menunggu mobil terdeteksi HC-SR04
  GATE_EXIT_PASSING     // Mobil keluar terdeteksi HC-SR04, menunggu mobil selesai lewat lalu tutup
};
GateState gateState = GATE_CLOSED;

uint8_t detectCounter = 0;
unsigned long gateOpenedAt = 0;
unsigned long exitClosedAt = 0;
bool exitCooldownActive = false;
unsigned long lastSensorRead = 0;
unsigned long lastFullLogAt = 0;
unsigned long totalMobil = 0;               // Jumlah mobil yang sedang terparkir (0..MAX_SLOT_PARKIR)

// State debounce push button keluar
int lastBtnState = HIGH;
int stableBtnState = HIGH;
unsigned long lastBtnDebounceAt = 0;
const unsigned long BTN_DEBOUNCE_MS = 50;

// ================== ANTRIAN & STATE QoS 2 ==================
// QoS 2 (Exactly Once): PUBLISH -> PUBREC -> PUBREL -> PUBCOMP
enum QoS2State { QOS2_IDLE, QOS2_WAIT_PUBREC, QOS2_WAIT_PUBCOMP };
QoS2State qosState = QOS2_IDLE;

struct EventItem {
  unsigned long packetId;
  unsigned long carCount;
};

const int QUEUE_SIZE = 20;
EventItem eventQueue[QUEUE_SIZE];
int qHead = 0, qTail = 0, qCount = 0;

unsigned long nextPacketId = 1;
EventItem activeEvent;
unsigned long lastSendTime = 0;
uint8_t retryCount = 0;

const unsigned long ACK_TIMEOUT_MS = 1500;  // Batas tunggu PUBREC / PUBCOMP (dipercepat 1.5 detik)
const uint8_t MAX_RETRY = 3;                // Maksimal percobaan ulang

bool wsConnected = false;

// ================== FUNGSI ANTRIAN ==================
bool enqueueEvent(unsigned long carCount) {
  if (qCount >= QUEUE_SIZE) {
    Serial.println(F("[QUEUE] Antrian penuh, event tidak dapat ditambahkan!"));
    return false;
  }
  eventQueue[qTail].packetId = nextPacketId++;
  eventQueue[qTail].carCount = carCount;
  qTail = (qTail + 1) % QUEUE_SIZE;
  qCount++;
  return true;
}

bool dequeueEvent(EventItem &out) {
  if (qCount == 0) return false;
  out = eventQueue[qHead];
  qHead = (qHead + 1) % QUEUE_SIZE;
  qCount--;
  return true;
}

// ================== BACA ULTRASONIK HC-SR04 ==================
float bacaJarakCm() {
  digitalWrite(TRIG_PIN, LOW);
  delayMicroseconds(2);
  digitalWrite(TRIG_PIN, HIGH);
  delayMicroseconds(10);
  digitalWrite(TRIG_PIN, LOW);

  long duration = pulseIn(ECHO_PIN, HIGH, 25000); // Timeout 25 ms (~4.3 m)
  if (duration == 0) return 999.0;                // Tidak ada pantulan
  return (duration * 0.0343) / 2.0;
}

// ================== PENGIRIMAN QoS 2 ==================
void kirimPublish(const EventItem &ev, bool isRetry) {
  String payload = "P#DATA#" + String(ev.packetId) + "#" + String(ev.carCount);
  webSocket.sendTXT(payload);
  lastSendTime = millis();
  Serial.print(isRetry ? F("[QoS2][RETRY] PUBLISH -> ") : F("[QoS2] PUBLISH -> "));
  Serial.println(payload);
}

void kirimPubRel(unsigned long packetId, bool isRetry) {
  String payload = "P#REL#" + String(packetId);
  webSocket.sendTXT(payload);
  lastSendTime = millis();
  Serial.print(isRetry ? F("[QoS2][RETRY] PUBREL -> ") : F("[QoS2] PUBREL -> "));
  Serial.println(payload);
}

void prosesAntrianQoS2() {
  if (!wsConnected) return;

  unsigned long now = millis();

  if (qosState == QOS2_IDLE) {
    if (dequeueEvent(activeEvent)) {
      retryCount = 0;
      qosState = QOS2_WAIT_PUBREC;
      kirimPublish(activeEvent, false);
    }
    return;
  }

  // Cek timeout menunggu PUBREC atau PUBCOMP
  if (now - lastSendTime > ACK_TIMEOUT_MS) {
    if (retryCount < MAX_RETRY) {
      retryCount++;
      if (qosState == QOS2_WAIT_PUBREC) {
        kirimPublish(activeEvent, true);
      } else if (qosState == QOS2_WAIT_PUBCOMP) {
        kirimPubRel(activeEvent.packetId, true);
      }
    } else {
      Serial.print(F("[QoS2][GAGAL] Batas retry tercapai untuk Packet ID: "));
      Serial.println(activeEvent.packetId);
      qosState = QOS2_IDLE; // Lepas agar antrian berikutnya bisa jalan
    }
  }
}

// ================== PROSES PESAN DARI BROKER ==================
void json_process(String jsontxt) {
  JsonDocument doc;
  DeserializationError error = deserializeJson(doc, jsontxt);
  if (error) {
    Serial.print(F("[ERROR] deserializeJson() gagal: "));
    Serial.println(error.c_str());
    return;
  }

  // Broker ACK: {"success":true,"pesan":"..."}
  if (doc["success"].is<bool>()) {
    return;
  }

  if (!doc["idsensor"].is<const char*>() || !doc["nilai"].is<const char*>()) {
    return;
  }

  if (String(doc["idsensor"].as<const char*>()) != String(sensorId)) {
    return;
  }

  String nilaiStr = String(doc["nilai"].as<const char*>());

  // Abaikan echo pesan Publisher sendiri ("P#...")
  if (nilaiStr.startsWith("P#")) {
    return;
  }

  // Proses balasan dari Subscriber ("S#REC#<id>" atau "S#COMP#<id>")
  Serial.print(F("[RX Subscriber] "));
  Serial.println(nilaiStr);

  if (nilaiStr.startsWith("S#REC#") && qosState == QOS2_WAIT_PUBREC) {
    unsigned long recId = nilaiStr.substring(6).toInt();
    if (recId == activeEvent.packetId) {
      Serial.print(F("[QoS2] PUBREC diterima untuk ID: "));
      Serial.println(recId);
      retryCount = 0;
      qosState = QOS2_WAIT_PUBCOMP;
      kirimPubRel(activeEvent.packetId, false);
    }
  } else if (nilaiStr.startsWith("S#COMP#") && qosState == QOS2_WAIT_PUBCOMP) {
    unsigned long compId = nilaiStr.substring(7).toInt();
    if (compId == activeEvent.packetId) {
      Serial.print(F("[QoS2] PUBCOMP diterima! Transaksi selesai untuk ID: "));
      Serial.println(compId);
      qosState = QOS2_IDLE;
    }
  }
}

void webSocketEvent(WStype_t type, uint8_t * payload, size_t length) {
  switch (type) {
    case WStype_DISCONNECTED:
      wsConnected = false;
      Serial.println(F("[WebSocket] Disconnected"));
      break;
    case WStype_CONNECTED:
      wsConnected = true;
      Serial.printf("[WebSocket] Connected to: %s\n", payload);
      break;
    case WStype_TEXT:
      json_process(String((char*)payload));
      break;
    case WStype_ERROR:
      Serial.println(F("[WebSocket] Error occurred"));
      break;
    default:
      break;
  }
}

// ================== LOGIKA GERBANG & ULTRASONIK ==================
void updateGerbang() {
  unsigned long now = millis();
  if (now - lastSensorRead < SENSOR_INTERVAL_MS) return;
  lastSensorRead = now;

  float jarak = bacaJarakCm();

  if (gateState == GATE_CLOSED) {
    // Jeda 3 detik setelah mobil keluar agar sensor masuk tidak langsung memicu gerbang terbuka lagi
    if (exitCooldownActive) {
      if (now - exitClosedAt < JEDA_SETELAH_KELUAR_MS) {
        detectCounter = 0;
        return;
      }
      exitCooldownActive = false;
    }

    if (jarak > 0 && jarak <= JARAK_DETEKSI_CM) {
      detectCounter++;
      if (detectCounter >= DEBOUNCE_COUNT) {
        detectCounter = 0;

        if (totalMobil >= MAX_SLOT_PARKIR) {
          if (now - lastFullLogAt >= 2000) {
            lastFullLogAt = now;
            Serial.print(F("[GERBANG] PARKIR PENUH ("));
            Serial.print(totalMobil);
            Serial.print(F("/"));
            Serial.print(MAX_SLOT_PARKIR);
            Serial.println(F(")! Gerbang tetap TERTUTUP."));
          }
          return;
        }

        gateState = GATE_OPEN;
        gateOpenedAt = now;
        gateServo.write(SERVO_BUKA);

        totalMobil++;
        Serial.print(F("[GERBANG] Mobil masuk terdeteksi ("));
        Serial.print(jarak);
        Serial.print(F(" cm). Gerbang DIBUKA. Terisi: "));
        Serial.print(totalMobil);
        Serial.print(F("/"));
        Serial.println(MAX_SLOT_PARKIR);

        enqueueEvent(totalMobil);
      }
    } else {
      detectCounter = 0;
    }
  } else if (gateState == GATE_OPEN) {
    // Tutup gerbang jika waktu minimal buka tercapai DAN kendaraan masuk sudah lewat
    if ((now - gateOpenedAt >= BUKA_MINIMAL_MS) && (jarak > JARAK_HYSTERESIS_CM)) {
      gateServo.write(SERVO_TUTUP);
      gateState = GATE_CLOSED;
      Serial.println(F("[GERBANG] Kendaraan masuk sudah lewat. Gerbang DITUTUP."));
    }
  } else if (gateState == GATE_EXIT_WAIT_CAR) {
    // Tunggu HC-SR04 mendeteksi kendaraan yang sedang keluar
    if (jarak > 0 && jarak <= JARAK_DETEKSI_CM) {
      detectCounter++;
      if (detectCounter >= DEBOUNCE_COUNT) {
        detectCounter = 0;
        gateState = GATE_EXIT_PASSING;
        Serial.print(F("[KELUAR] Kendaraan terdeteksi HC-SR04 ("));
        Serial.print(jarak);
        Serial.println(F(" cm). Menunggu lewat..."));
      }
    } else {
      detectCounter = 0;
    }
  } else if (gateState == GATE_EXIT_PASSING) {
    // Setelah kendaraan keluar melewati sensor, tutup gerbang kembali dan aktifkan jeda 3 detik
    if (jarak > JARAK_HYSTERESIS_CM) {
      gateServo.write(SERVO_TUTUP);
      gateState = GATE_CLOSED;
      exitClosedAt = now;
      exitCooldownActive = true;
      detectCounter = 0;
      Serial.println(F("[KELUAR] Kendaraan sudah lewat. Gerbang DITUTUP (jeda 3 detik)."));
    }
  }
}

// ================== LOGIKA TOMBOL MOBIL KELUAR (GPIO 4 -> GND) ==================
void updateTombolKeluar() {
  int reading = digitalRead(BTN_KELUAR_PIN);
  unsigned long now = millis();

  if (reading != lastBtnState) {
    lastBtnDebounceAt = now;
    lastBtnState = reading;
  }

  if ((now - lastBtnDebounceAt) >= BTN_DEBOUNCE_MS) {
    if (reading != stableBtnState) {
      stableBtnState = reading;

      // Aktif LOW (INPUT_PULLUP: tombol ditekan = LOW)
      if (stableBtnState == LOW) {
        if (gateState != GATE_CLOSED) {
          Serial.println(F("[KELUAR] Gerbang masih aktif, tunggu gerbang tertutup."));
          return;
        }
        if (totalMobil > 0) {
          totalMobil--;
          detectCounter = 0;
          gateState = GATE_EXIT_WAIT_CAR;
          gateOpenedAt = now;
          gateServo.write(SERVO_BUKA);

          Serial.print(F("[KELUAR] Tombol ditekan, gerbang DIBUKA. Terisi: "));
          Serial.print(totalMobil);
          Serial.print(F("/"));
          Serial.println(MAX_SLOT_PARKIR);

          enqueueEvent(totalMobil);
        } else {
          Serial.println(F("[KELUAR] Parkiran sudah kosong (0/10)."));
        }
      }
    }
  }
}

void setup() {
  Serial.begin(115200);
  delay(300);

  pinMode(TRIG_PIN, OUTPUT);
  pinMode(ECHO_PIN, INPUT);
  pinMode(BTN_KELUAR_PIN, INPUT_PULLUP);

  gateServo.attach(SERVO_PIN);
  gateServo.write(SERVO_TUTUP);

  Serial.println(F("Connecting to Wi-Fi..."));
  // Hapus SSID & password WiFi yang tersimpan agar portal konfigurasi muncul kembali
  // (Setelah selesai setting WiFi baru, beri komentar '//' pada baris resetSettings() jika tidak ingin reset setiap reboot)
  // wifiManager.resetSettings();
  wifiManager.setConfigPortalTimeout(60);
  if (!wifiManager.autoConnect("ESP32_Publisher_Gerbang")) {
    Serial.println(F("Gagal terhubung ke WiFi, restart..."));
    delay(5000);
    ESP.restart();
  }

  Serial.println(F("WiFi Connected"));
  Serial.print(F("IP Address: "));
  Serial.println(WiFi.localIP());

  String websocket_url = "/?idsensor=" + String(sensorId) + "&passkey=" + passwd;
  Serial.print(F("Connecting WebSocket: "));
  Serial.println(websocket_url);

  webSocket.beginSSL(websocket_host, websocket_port, websocket_url.c_str());
  webSocket.onEvent(webSocketEvent);
  webSocket.setReconnectInterval(3000);

  Serial.println(F("Publisher Gerbang Otomatis (QoS 2) siap..."));
}

void loop() {
  webSocket.loop();
  updateTombolKeluar();
  updateGerbang();
  prosesAntrianQoS2();
}
