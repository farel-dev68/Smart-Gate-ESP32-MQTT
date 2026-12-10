#include <WiFi.h>
#include <WebSocketsClient.h>
#include <ArduinoJson.h>
#include <WiFiManager.h>
#include <Wire.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SH110X.h>
#include "secrets.h"

// ================== KONFIGURASI PIN OLED (SESUAIKAN SENDIRI) ==================
#define OLED_SDA 21
#define OLED_SCL 22
#define SCREEN_WIDTH 128
#define SCREEN_HEIGHT 64
#define OLED_ADDR 0x3C

// ================== KONFIGURASI BROKER IOTKU.ORG ==================
const char* websocket_host = "iotku.org";
const uint16_t websocket_port = 443;
const char* sensorId = SECRET_SENSOR_ID;    // Diambil dari secrets.h
String passwd = SECRET_PASSKEY;             // Diambil dari secrets.h
bool is_device = false;                     // Subscriber = listener

WiFiManager wifiManager;
WebSocketsClient webSocket;
Adafruit_SH1106G display = Adafruit_SH1106G(SCREEN_WIDTH, SCREEN_HEIGHT, &Wire, -1);

// ================== KONFIGURASI PARKIR & STATE QoS 2 ==================
const unsigned long MAX_SLOT_PARKIR = 10;   // Kapasitas maksimal slot parkir
unsigned long totalMobil = 0;
unsigned long lastCommittedPacketId = 0;
unsigned long pendingPacketId = 0;
unsigned long pendingCarCount = 0;
String statusQoS2 = "Menunggu data...";
bool wsConnected = false;

// ================== UPDATE TAMPILAN OLED ==================
void updateOLED() {
  display.clearDisplay();
  display.setTextColor(SH110X_WHITE);

  // Header status koneksi
  display.setTextSize(1);
  display.setCursor(0, 0);
  display.print(F("Parkir | "));
  display.println(wsConnected ? F("ONLINE") : F("OFFLINE"));
  display.drawLine(0, 10, SCREEN_WIDTH, 10, SH110X_WHITE);

  if (totalMobil >= MAX_SLOT_PARKIR) {
    // Tampilan saat slot parkir penuh (10/10)
    display.setTextSize(1);
    display.setCursor(0, 14);
    display.print(F("Slot: "));
    display.print(totalMobil);
    display.print(F("/"));
    display.println(MAX_SLOT_PARKIR);

    display.setTextSize(2);
    display.setCursor(0, 28);
    display.println(F("PARKIR"));
    display.setCursor(0, 44);
    display.setTextSize(1);
    display.println(F("SUDAH PENUH!"));
  } else {
    // Tampilan normal saat masih ada slot tersedia
    display.setTextSize(1);
    display.setCursor(0, 14);
    display.print(F("Terisi (Sisa "));
    display.print(MAX_SLOT_PARKIR - totalMobil);
    display.println(F("):"));

    display.setTextSize(3);
    display.setCursor(0, 26);
    display.print(totalMobil);
    display.setTextSize(1);
    display.print(F(" /"));
    display.println(MAX_SLOT_PARKIR);
  }

  // Status QoS 2 di bagian bawah
  display.setTextSize(1);
  display.setCursor(0, 56);
  display.print(F("QoS2: "));
  display.println(statusQoS2);

  display.display();
}

// ================== KIRIM BALASAN QoS 2 ==================
void kirimPubRec(unsigned long packetId) {
  String msg = "S#REC#" + String(packetId);
  webSocket.sendTXT(msg);
  Serial.print(F("[QoS2] Kirim PUBREC -> "));
  Serial.println(msg);
}

void kirimPubComp(unsigned long packetId) {
  String msg = "S#COMP#" + String(packetId);
  webSocket.sendTXT(msg);
  Serial.print(F("[QoS2] Kirim PUBCOMP -> "));
  Serial.println(msg);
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

  // Abaikan echo balasan milik Subscriber sendiri ("S#...")
  if (nilaiStr.startsWith("S#")) {
    return;
  }

  // 1. Terima PUBLISH dari Publisher: "P#DATA#<packetId>#<carCount>"
  if (nilaiStr.startsWith("P#DATA#")) {
    String rest = nilaiStr.substring(7); // "<packetId>#<carCount>"
    int sepIdx = rest.indexOf('#');
    if (sepIdx == -1) return;

    unsigned long packetId = rest.substring(0, sepIdx).toInt();
    unsigned long carCount = rest.substring(sepIdx + 1).toInt();

    Serial.print(F("[QoS2] PUBLISH diterima | ID: "));
    Serial.print(packetId);
    Serial.print(F(" | Mobil: "));
    Serial.println(carCount);

    // Simpan hanya jika belum pernah diproses (anti duplikasi QoS 2)
    if (packetId != lastCommittedPacketId && packetId != pendingPacketId) {
      pendingPacketId = packetId;
      pendingCarCount = carCount;
      statusQoS2 = "REC ID#" + String(packetId);
      updateOLED();
    } else {
      Serial.println(F("[QoS2] Duplikat PUBLISH diabaikan, tetap kirim PUBREC."));
    }

    kirimPubRec(packetId);
    return;
  }

  // 2. Terima PUBREL dari Publisher: "P#REL#<packetId>"
  if (nilaiStr.startsWith("P#REL#")) {
    unsigned long packetId = nilaiStr.substring(6).toInt();
    Serial.print(F("[QoS2] PUBREL diterima | ID: "));
    Serial.println(packetId);

    // Commit data ke tampilan OLED saat PUBREL diterima
    if (packetId == pendingPacketId) {
      totalMobil = pendingCarCount;
      lastCommittedPacketId = pendingPacketId;
      pendingPacketId = 0;
      statusQoS2 = "OK ID#" + String(packetId);
      updateOLED();
    } else {
      Serial.println(F("[QoS2] Duplikat PUBREL, tetap kirim PUBCOMP."));
    }

    kirimPubComp(packetId);
    return;
  }
}

void webSocketEvent(WStype_t type, uint8_t * payload, size_t length) {
  switch (type) {
    case WStype_DISCONNECTED:
      wsConnected = false;
      statusQoS2 = "Terputus";
      updateOLED();
      Serial.println(F("[WebSocket] Disconnected"));
      break;
    case WStype_CONNECTED:
      wsConnected = true;
      statusQoS2 = "Siap";
      updateOLED();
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

void setup() {
  Serial.begin(115200);
  delay(300);

  // Inisialisasi OLED 1.3" SH1106
  Wire.begin(OLED_SDA, OLED_SCL);
  Wire.setClock(400000); // Fast I2C (400 kHz) agar refresh OLED tidak menghambat WebSocket
  if (!display.begin(OLED_ADDR, true)) {
    Serial.println(F("OLED SH1106 gagal diinisialisasi!"));
  } else {
    display.clearDisplay();
    display.setTextSize(1);
    display.setTextColor(SH110X_WHITE);
    display.setCursor(0, 20);
    display.println(F("Connecting WiFi..."));
    display.display();
  }

  Serial.println(F("Connecting to Wi-Fi..."));
  // Hapus SSID & password WiFi yang tersimpan agar portal konfigurasi muncul kembali
  // (Setelah selesai setting WiFi baru, beri komentar '//' pada baris resetSettings() jika tidak ingin reset setiap reboot)
  // wifiManager.resetSettings();
  wifiManager.setConfigPortalTimeout(60);
  if (!wifiManager.autoConnect("ESP32_Subscriber_OLED")) {
    Serial.println(F("Gagal terhubung ke WiFi, restart..."));
    delay(5000);
    ESP.restart();
  }

  Serial.println(F("WiFi Connected"));
  Serial.print(F("IP Address: "));
  Serial.println(WiFi.localIP());

  updateOLED();

  String websocket_url = "/?idsensor=" + String(sensorId) + "&passkey=" + passwd + "&is_device=" + is_device;
  Serial.print(F("Connecting WebSocket: "));
  Serial.println(websocket_url);

  webSocket.beginSSL(websocket_host, websocket_port, websocket_url.c_str());
  webSocket.onEvent(webSocketEvent);
  webSocket.setReconnectInterval(3000);

  Serial.println(F("Subscriber OLED (QoS 2) siap menerima data..."));
}

void loop() {
  webSocket.loop();
}
