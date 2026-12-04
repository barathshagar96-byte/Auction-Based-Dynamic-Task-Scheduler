#include <ESP8266WiFi.h>
#include <Wire.h>
#include "DHT.h"                // Library Manager: "DHT sensor library" (Adafruit)

// ---------- Fill these in ----------
const char* ssid     = "YOUR_WIFI_NAME";
const char* password = "YOUR_WIFI_PASSWORD";
const char* qnxIP    = "10.114.40.188";   // IP of the QNX VM
const uint16_t qnxPort = 5000;
// -----------------------------------

// Pins (NodeMCU label in brackets). The numbers are GPIO numbers.
#define SDA_PIN 4        // [D2] I2C data  -> MPU6050
#define SCL_PIN 5        // [D1] I2C clock -> MPU6050
#define MQ135_PIN A0     // [A0] MQ135 analog output (through the 10k/15k divider)
#define DHTPIN 14        // [D5] DHT11 data
#define TRIG 12          // [D6] HC-SR04 trigger
#define ECHO 13          // [D7] HC-SR04 echo (through the 1k/2k divider)
#define BTN 16           // [D0] override button: one leg to 3V3, other leg to D0

#define DHTTYPE DHT11
#define MPU_ADDR 0x68

#define SEND_MS 200      // how often a reading line is sent to QNX
#define DHT_MS 2000      // DHT11 is slow, so it is read less often

DHT dht(DHTPIN, DHTTYPE);
WiFiClient client;

float lastTemp = 0;
unsigned long lastDht = 0;
unsigned long lastSend = 0;
float gyroOff[3] = {0, 0, 0};   // gyro zero offsets, measured at start-up

// ---------------- MQ135 on the analog pin A0 ----------------
// Returns the voltage at A0 in millivolts (about 0 - 3000).
// NodeMCU boards have a built-in divider, so A0 accepts up to about 3.2 V.
// The ESP8266 ADC is noisy, so 8 readings are averaged.
int readMQ135() {
  long sum = 0;
  for (int i = 0; i < 8; i++) {
    sum += analogRead(MQ135_PIN);       // 0 - 1023
    delay(2);
  }
  float raw = sum / 8.0;
  return (int)(raw * 3200.0 / 1023.0);  // convert to millivolts
}

// ---------------- Ultrasonic ----------------
// One measurement in cm, or 999 if there was no valid echo
float readDistanceOnce() {
  digitalWrite(TRIG, LOW);  delayMicroseconds(2);
  digitalWrite(TRIG, HIGH); delayMicroseconds(10);
  digitalWrite(TRIG, LOW);
  long dur = pulseIn(ECHO, HIGH, 12000);   // 12 ms timeout (about 2 m)
  if (dur == 0) return 999.0;
  float cm = dur * 0.0343 / 2;
  if (cm < 2.0) return 999.0;              // closer than 2 cm is not a valid reading
  return cm;
}

// Takes 5 measurements and returns the MIDDLE one (the median).
// A single wrong echo in open space is thrown away this way.
// Returns -1 if there is no object.
float readDistanceCm() {
  float v[5];
  for (int i = 0; i < 5; i++) {
    v[i] = readDistanceOnce();
    delay(5);
  }
  for (int i = 1; i < 5; i++) {            // sort the 5 values
    float key = v[i];
    int j = i - 1;
    while (j >= 0 && v[j] > key) { v[j + 1] = v[j]; j--; }
    v[j + 1] = key;
  }
  float m = v[2];
  return (m >= 999.0) ? -1.0 : m;
}

// ---------------- MPU6050 ----------------
// Reads acceleration (in g) and rotation speed (in degrees/second)
bool readMPUraw(float a[3], float g[3]) {
  Wire.beginTransmission(MPU_ADDR);
  Wire.write(0x3B);
  if (Wire.endTransmission(false) != 0) return false;
  if (Wire.requestFrom((uint8_t)MPU_ADDR, (uint8_t)14) != 14) return false;
  uint8_t b[14];
  for (int i = 0; i < 14; i++) b[i] = Wire.read();
  a[0] = (int16_t)((b[0] << 8) | b[1])  / 16384.0;
  a[1] = (int16_t)((b[2] << 8) | b[3])  / 16384.0;
  a[2] = (int16_t)((b[4] << 8) | b[5])  / 16384.0;
  g[0] = (int16_t)((b[8] << 8) | b[9])  / 131.0;
  g[1] = (int16_t)((b[10] << 8) | b[11]) / 131.0;
  g[2] = (int16_t)((b[12] << 8) | b[13]) / 131.0;
  return true;
}

// vib = SHAKING  (how far the total acceleration is from 1 g, 0 when still)
// rot = TURNING  (how fast the board is rotating, in degrees/second)
// Both are -1 if the MPU6050 could not be read
void readMotion(float &vib, float &rot) {
  float a[3], g[3];
  if (!readMPUraw(a, g)) { vib = -1.0; rot = -1.0; return; }
  vib = fabs(sqrt(a[0]*a[0] + a[1]*a[1] + a[2]*a[2]) - 1.0);
  float gx = g[0] - gyroOff[0], gy = g[1] - gyroOff[1], gz = g[2] - gyroOff[2];
  rot = sqrt(gx*gx + gy*gy + gz*gz);
}

// ---------------- Wi-Fi / TCP ----------------
bool ensureLink() {
  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("Wi-Fi lost, reconnecting...");
    WiFi.reconnect();
    delay(1000);
    return false;
  }
  if (!client.connected()) {
    client.stop();
    Serial.println("Connecting to QNX...");
    if (client.connect(qnxIP, qnxPort)) {
      client.setNoDelay(true);   // send small packets immediately (lower latency)
      Serial.println("Connected to QNX!");
    } else {
      Serial.println("QNX not reachable, retrying...");
      delay(1000);
      return false;
    }
  }
  return true;
}

void setup() {
  Serial.begin(115200);
  delay(200);
  Wire.begin(SDA_PIN, SCL_PIN);
  dht.begin();
  pinMode(TRIG, OUTPUT);
  pinMode(ECHO, INPUT);
  pinMode(BTN, INPUT_PULLDOWN_16);       // GPIO16 pull-down, button pressed = HIGH

  Wire.beginTransmission(MPU_ADDR);
  Wire.write(0x6B); Wire.write(0);          // wake up MPU6050
  Wire.endTransmission();
  delay(100);

  // Measure the gyro's resting error so that "not moving" reads 0
  Serial.println("Calibrating gyro - keep the board STILL for 1 second...");
  float sum[3] = {0, 0, 0};
  int n = 0;
  for (int i = 0; i < 200; i++) {
    float a[3], g[3];
    if (readMPUraw(a, g)) {
      sum[0] += g[0]; sum[1] += g[1]; sum[2] += g[2];
      n++;
    }
    delay(5);
  }
  if (n > 0) for (int k = 0; k < 3; k++) gyroOff[k] = sum[k] / n;
  else Serial.println("MPU6050 NOT found - check SDA, SCL and power");

  Serial.println("Connecting to Wi-Fi...");
  WiFi.mode(WIFI_STA);
  WiFi.begin(ssid, password);
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }
  Serial.println();
  Serial.print("ESP8266 IP: ");
  Serial.println(WiFi.localIP());
}

void loop() {
  if (!ensureLink()) return;

  unsigned long now = millis();

  // DHT11 only updates about once per second, so read it slowly and keep the last good value
  if (now - lastDht >= DHT_MS) {
    float t = dht.readTemperature();
    if (!isnan(t)) lastTemp = t;
    lastDht = now;
  }

  if (now - lastSend >= SEND_MS) {
    lastSend = now;

    int mq135 = readMQ135();
    float vib, rot;
    readMotion(vib, rot);
    float dist = readDistanceCm();
    int btn = (digitalRead(BTN) == HIGH) ? 1 : 0;   // 1 = emergency override pressed

    char line[160];
    snprintf(line, sizeof(line),
             "GAS=%d,VIB=%.2f,ROT=%.0f,TEMP=%.1f,DIST=%.1f,BTN=%d\n",
             mq135, vib, rot, lastTemp, dist, btn);

    client.print(line);
    Serial.print(line);
  }
}
