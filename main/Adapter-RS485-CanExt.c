#include <stdio.h>
#include <string.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdbool.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "freertos/event_groups.h"
#include "driver/uart.h"
#include "driver/gpio.h"
#include "driver/spi_master.h"
#include "esp_log.h"
#include "esp_heap_caps.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "esp_timer.h"
#include "nvs_flash.h"
#include "mqtt_client.h"
#include "esp_task_wdt.h"
#include "esp_system.h"

static const char *TAG_CAN = "CAN_BUS";
static const char *TAG_RS485 = "RS485_PROXY";
static const char *TAG_WIFI = "WIFI_STA";
static const char *TAG_MQTT = "MQTT_PUB";

#define WIFI_SSID      "myhome"
#define WIFI_PASS      "Qw3Dfg###"
#define WIFI_MAX_RETRY 10

#define MQTT_BROKER_URI "mqtt://192.168.1.43:1883"
#define MQTT_TOPIC "solar/battery/state"
#define MQTT_USER "mqttuser"
#define MQTT_PASS "mqttuser"

#define MQTT_TOPIC_REBOOT_SET   "solar/battery/reboot/set"
#define MQTT_TOPIC_REBOOT_STATE "solar/battery/reboot/state"

#define HA_DISCOVERY_PREFIX "homeassistant"
#define HA_NODE_ID "solar_battery"
#define HA_DEVICE_DICT "\"device\":{\"identifiers\":[\"esp32_solar_bat\"],\"name\":\"Solar Battery\",\"manufacturer\":\"ESP32 Proxy\"}"

static int s_retry_num = 0;
static volatile bool s_sta_has_ip = false;
static volatile bool s_mqtt_connected = false;
static esp_timer_handle_t s_wifi_reconnect_timer;
static volatile bool s_need_ha_discovery = false;
static volatile bool s_reboot_requested = false;

// Флаги публикации discovery для паков (не публиковать дважды за сессию)
static bool s_pack_disc_published[16][2];

#define SERIAL_PORT UART_NUM_2
#define BAUDRATE 9600
#define TX_PIN 17
#define RX_PIN 16

#define PIN_NUM_MISO 19
#define PIN_NUM_MOSI 23
#define PIN_NUM_CLK  18
#define PIN_NUM_CS   5

#define SOI '~'
#define EOI 0x0D
#define VER "20"
#define ADR "02"
#define CID1 "46"
#define RTN_NORMAL "00"

#define CAN_SFF_MASK 0x000007FFU

#define MCP_RXF0SIDH    0x00
#define MCP_CANINTF     0x2C
#define MCP_CANCTRL     0x0F
#define MCP_CANSTAT     0x0E
#define MCP_CNF1        0x2A
#define MCP_CNF2        0x29
#define MCP_CNF3        0x28
#define MCP_READ        0x03
#define MCP_WRITE       0x02
#define MCP_BITMOD      0x05
#define MCP_RESET       0xC0
#define MCP_RTS_TX0     0x81
#define MCP_TXB0CTRL    0x30
#define MCP_TXB0SIDH    0x31

#define CAN_DATA_TIMEOUT_MS 5000
#define BAT_CAPACITY_FALLBACK_AH 50
#define RS485_LINK_TIMEOUT_MS    30000

#define MAX_PS_VALUE        16
#define CELLS_PER_PACK      15
#define PACK_USED_THRESHOLD 8

typedef struct {
    uint16_t cells[CELLS_PER_PACK];
    bool     cell_valid[CELLS_PER_PACK];
    uint8_t  cells_covered;
    uint16_t pack_mv;
    bool     pack_valid;
    uint16_t avg_cell_mv;
    bool     avg_valid;
    uint32_t last_tick;
} pack_cells_t;

static pack_cells_t g_packs[MAX_PS_VALUE][2];

// Снимок данных по одному паку для MQTT
typedef struct {
    uint8_t  ps;        // 0..15
    uint8_t  page;      // 0=LO, 1=HI
    uint16_t v_mv;      // напряжение пака, мВ
    uint16_t cmin;      // минимум ячейки (по реальным), мВ
    uint16_t cmax;      // максимум ячейки (по реальным), мВ
    uint8_t  covered;   // сколько ячеек реально получено (0..15)
    uint16_t cells[CELLS_PER_PACK]; // все ячейки (fallback = avg, если не получена)
} pack_info_t;

typedef struct {
    uint16_t voltage;
    int16_t  current;
    uint8_t  soc;
    uint8_t  avg_soh;
    uint8_t  min_soh;
    uint16_t cycle_count;

    uint16_t cell_max;
    uint16_t cell_min;
    uint16_t cell_max_module;
    uint16_t cell_min_module;

    int16_t  temp_cell_avg;
    int16_t  temp_cell_max;
    int16_t  temp_cell_min;
    int16_t  temp_cell_max_module;
    int16_t  temp_cell_min_module;

    int16_t  temp_bms_avg;
    int16_t  temp_bms_max;
    int16_t  temp_bms_min;
    int16_t  temp_bms_max_module;
    int16_t  temp_bms_min_module;

    uint32_t charge_vol_limit;
    uint32_t discharge_vol_limit;
    int16_t  max_chg_current;
    int16_t  max_dis_current;
    uint8_t  status;

    uint16_t cell_mv[CELLS_PER_PACK];
    uint8_t  cells_covered;
    uint16_t pack_v_mv;
} BatteryState;

typedef struct {
    uint32_t can_id;
    uint8_t  dlc;
    uint8_t  data[8];
} can_frame_t;

BatteryState bat;
SemaphoreHandle_t batMutex;
spi_device_handle_t spi;

static uint8_t *spi_tx_buf_dma;
static uint8_t *spi_rx_buf_dma;

static TickType_t s_last_limits_tick = 0;
static TickType_t s_last_telemetry_tick = 0;
static bool s_seen_limits = false;
static bool s_seen_telemetry = false;
static bool s_can_fresh_logged = false;

static volatile TickType_t s_last_rs485_tick = 0;
static volatile bool s_rs485_seen = false;

static uint8_t scale_percent(uint16_t raw) {
    if (raw > 100) raw = (uint16_t)((raw + 5) / 10);
    if (raw > 100) raw = 100;
    return (uint8_t)raw;
}

static uint16_t to_deci_kelvin(int16_t deci_c) {
    int32_t k = (int32_t)deci_c + 2731;
    if (k < 0) return 0;
    if (k > 0xFFFF) return 0xFFFF;
    return (uint16_t)k;
}

// ============================================================================
//                           DRIVER CAN
// ============================================================================

void mcp2515_reset() {
    spi_transaction_t t = { .length = 8, .flags = SPI_TRANS_USE_TXDATA };
    t.tx_data[0] = MCP_RESET;
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));
    vTaskDelay(pdMS_TO_TICKS(10));
}

void mcp2515_write_reg(uint8_t reg, uint8_t value) {
    spi_transaction_t t = { .length = 24, .flags = SPI_TRANS_USE_TXDATA };
    t.tx_data[0] = MCP_WRITE; t.tx_data[1] = reg; t.tx_data[2] = value;
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));
}

void mcp2515_modify_reg(uint8_t reg, uint8_t mask, uint8_t data) {
    spi_transaction_t t = { .length = 32, .flags = SPI_TRANS_USE_TXDATA };
    t.tx_data[0] = MCP_BITMOD; t.tx_data[1] = reg;
    t.tx_data[2] = mask; t.tx_data[3] = data;
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));
}

uint8_t mcp2515_read_reg(uint8_t reg) {
    spi_transaction_t t = { .length = 24, .flags = SPI_TRANS_USE_TXDATA | SPI_TRANS_USE_RXDATA };
    t.tx_data[0] = MCP_READ; t.tx_data[1] = reg; t.tx_data[2] = 0x00;
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));
    return t.rx_data[2];
}

void mcp2515_send_frame(uint16_t id, const uint8_t *data, uint8_t len) {
    if (len > 8) len = 8;
    memset(spi_tx_buf_dma, 0, 16);
    spi_tx_buf_dma[0] = MCP_WRITE; spi_tx_buf_dma[1] = MCP_TXB0SIDH;
    spi_tx_buf_dma[2] = (uint8_t)(id >> 3);
    spi_tx_buf_dma[3] = (uint8_t)((id & 0x07) << 5);
    spi_tx_buf_dma[6] = len;
    memcpy(&spi_tx_buf_dma[7], data, len);
    spi_transaction_t t = { .length = (7 + len) * 8, .tx_buffer = spi_tx_buf_dma };
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));
    spi_transaction_t rts = { .length = 8, .flags = SPI_TRANS_USE_TXDATA };
    rts.tx_data[0] = MCP_RTS_TX0;
    ESP_ERROR_CHECK(spi_device_transmit(spi, &rts));
}

static void handle_ext_frame(uint32_t id, const uint8_t *data, uint8_t dlc) {
    if (dlc < 8) return;

    uint8_t sa = id & 0xFF;
    uint8_t ps = (id >> 8) & 0xFF;
    if (ps < 0x08 || ps > 0x0F) return;

    uint8_t sa_type = sa & 0x7F;
    uint8_t page = (sa & 0x80) ? 1 : 0;

    if (sa_type != 0x22 && sa_type != 0x21) return;

    if (xSemaphoreTake(batMutex, portMAX_DELAY) != pdTRUE) return;
    pack_cells_t *p = &g_packs[ps][page];

    if (sa_type == 0x22) {
        uint16_t v1 = ((uint16_t)data[0] << 8) | data[1];
        uint8_t  i1 = data[2];
        uint16_t v2 = ((uint16_t)data[3] << 8) | data[4];
        uint8_t  i2 = data[5];
        if (i1 < CELLS_PER_PACK && v1 >= 2500 && v1 <= 3700) {
            p->cells[i1] = v1;
            if (!p->cell_valid[i1]) { p->cell_valid[i1] = true; p->cells_covered++; }
        }
        if (i2 < CELLS_PER_PACK && v2 >= 2500 && v2 <= 3700) {
            p->cells[i2] = v2;
            if (!p->cell_valid[i2]) { p->cell_valid[i2] = true; p->cells_covered++; }
        }
        p->last_tick = xTaskGetTickCount();
} else if (sa_type == 0x21) {
    uint16_t pack = ((uint16_t)data[0] << 8) | data[1];
    uint16_t avg  = ((uint16_t)data[4] << 8) | data[5];

    // pack из SA 0x21 — в 0.01 В (5175 = 51.75 В).
    // Проверка на оба варианта (0.01В и мВ) — на случай других прошивок.
    if (pack >= 4500 && pack <= 5500) {
        p->pack_mv = (uint16_t)(pack * 10);   // 0.01В → мВ
        p->pack_valid = true;
    } else if (pack >= 45000 && pack <= 55000) {
        p->pack_mv = pack;                    // уже мВ
        p->pack_valid = true;
    }

    if (avg >= 2500 && avg <= 3700) {         // avg уже в мВ
        p->avg_cell_mv = avg;
        p->avg_valid = true;
    }
}

    xSemaphoreGive(batMutex);
}

void update_battery_from_can(const can_frame_t *frame) {
    if (xSemaphoreTake(batMutex, portMAX_DELAY) == pdTRUE) {
        switch (frame->can_id) {
            case 0x351:
                bat.charge_vol_limit = ((frame->data[1] << 8) | frame->data[0]) * 100;
                bat.max_chg_current  = (int16_t)((frame->data[3] << 8) | frame->data[2]);
                bat.max_dis_current  = (int16_t)((frame->data[5] << 8) | frame->data[4]);
                if (bat.discharge_vol_limit == 0) bat.discharge_vol_limit = 45000;
                s_last_limits_tick = xTaskGetTickCount();
                s_seen_limits = true;
                break;
            case 0x355:
                bat.soc     = scale_percent((uint16_t)((frame->data[1] << 8) | frame->data[0]));
                bat.avg_soh = scale_percent((uint16_t)((frame->data[3] << 8) | frame->data[2]));
                bat.min_soh = bat.avg_soh;
                break;
            case 0x356:
                bat.voltage = ((frame->data[1] << 8) | frame->data[0]);
                bat.current = -(int16_t)((frame->data[3] << 8) | frame->data[2]);
                bat.temp_cell_avg = (int16_t)((frame->data[5] << 8) | frame->data[4]);
                {
                    uint16_t avg_cell_mv = (bat.voltage * 10) / 15;
                    bat.cell_max = avg_cell_mv;
                    bat.cell_min = avg_cell_mv;
                    bat.temp_cell_max = bat.temp_cell_avg;
                    bat.temp_cell_min = bat.temp_cell_avg;
                    bat.temp_bms_avg = bat.temp_cell_avg;
                }
                s_last_telemetry_tick = xTaskGetTickCount();
                s_seen_telemetry = true;
                break;
            case 0x35C:
                bat.status = frame->data[0];
                break;
        }
        xSemaphoreGive(batMutex);
    }
}

// Снимок "лучшего пака" — используется в 61h, 42h, базовых MQTT-сенсорах
static bool battery_snapshot(BatteryState *out) {
    bool fresh = false;
    memset(out, 0, sizeof(*out));
    if (xSemaphoreTake(batMutex, portMAX_DELAY) == pdTRUE) {
        *out = bat;
        TickType_t now = xTaskGetTickCount();
        TickType_t timeout = pdMS_TO_TICKS(CAN_DATA_TIMEOUT_MS);
        fresh = s_seen_limits && s_seen_telemetry &&
                (TickType_t)(now - s_last_limits_tick) <= timeout &&
                (TickType_t)(now - s_last_telemetry_tick) <= timeout;

        pack_cells_t *best = NULL;
        int best_n = -1;
        for (int ps = 0; ps < MAX_PS_VALUE; ps++) {
            for (int pg = 0; pg < 2; pg++) {
                if (g_packs[ps][pg].cells_covered > best_n) {
                    best_n = g_packs[ps][pg].cells_covered;
                    best = &g_packs[ps][pg];
                }
            }
        }

        out->cells_covered = 0;
        out->pack_v_mv = 0;

        if (best && best->cells_covered >= PACK_USED_THRESHOLD) {
            uint16_t fallback = best->avg_valid ? best->avg_cell_mv :
                                (best->pack_valid ? best->pack_mv / 15 : 3300);
            uint16_t real_min = 65535, real_max = 0;
            for (int i = 0; i < CELLS_PER_PACK; i++) {
                if (best->cell_valid[i]) {
                    out->cell_mv[i] = best->cells[i];
                    if (best->cells[i] < real_min) real_min = best->cells[i];
                    if (best->cells[i] > real_max) real_max = best->cells[i];
                } else {
                    out->cell_mv[i] = fallback;
                }
            }
            out->cells_covered = best->cells_covered;

            if (best->pack_valid && best->pack_mv >= 40000 && best->pack_mv <= 60000) {
                out->pack_v_mv = best->pack_mv;
                out->voltage = best->pack_mv / 10;
            }
            if (real_min != 65535 && real_max > 0) {
                out->cell_min = real_min;
                out->cell_max = real_max;
            }
        }
        xSemaphoreGive(batMutex);
    }
    if (!fresh) {
        out->max_chg_current = 0;
        out->max_dis_current = 0;
        out->current = 0;
        out->status = 0;
        out->cells_covered = 0;
    }
    return fresh;
}

// Снимок ВСЕХ паков с данными (для MQTT packs[])
static int get_all_packs(pack_info_t *out, int max_count) {
    int n = 0;
    if (xSemaphoreTake(batMutex, portMAX_DELAY) == pdTRUE) {
        for (int ps = 0; ps < MAX_PS_VALUE && n < max_count; ps++) {
            for (int pg = 0; pg < 2 && n < max_count; pg++) {
                pack_cells_t *p = &g_packs[ps][pg];
                if (p->cells_covered == 0 && !p->pack_valid) continue;

                pack_info_t *pi = &out[n++];
                pi->ps = ps;
                pi->page = pg;
                pi->v_mv = p->pack_mv;
                pi->covered = p->cells_covered;

                uint16_t fallback = p->avg_valid ? p->avg_cell_mv :
                                    (p->pack_valid ? p->pack_mv / 15 : 3300);
                uint16_t real_min = 65535, real_max = 0;
                for (int i = 0; i < CELLS_PER_PACK; i++) {
                    if (p->cell_valid[i]) {
                        pi->cells[i] = p->cells[i];
                        if (p->cells[i] < real_min) real_min = p->cells[i];
                        if (p->cells[i] > real_max) real_max = p->cells[i];
                    } else {
                        pi->cells[i] = fallback;
                    }
                }
                pi->cmin = (real_min == 65535) ? 0 : real_min;
                pi->cmax = real_max;
            }
        }
        xSemaphoreGive(batMutex);
    }
    return n;
}

static uint64_t rs485_silence_ms(void) {
    TickType_t ref = s_rs485_seen ? s_last_rs485_tick : 0;
    return (uint64_t)(TickType_t)(xTaskGetTickCount() - ref) * portTICK_PERIOD_MS;
}

void mcp2515_read_and_process() {
    memset(spi_tx_buf_dma, 0, 15);
    memset(spi_rx_buf_dma, 0, 15);
    spi_tx_buf_dma[0] = MCP_READ;
    spi_tx_buf_dma[1] = 0x61;

    spi_transaction_t t = { .length = 15 * 8,
                            .tx_buffer = spi_tx_buf_dma, .rx_buffer = spi_rx_buf_dma };
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));

    uint8_t sidh     = spi_rx_buf_dma[2];
    uint8_t sidl     = spi_rx_buf_dma[3];
    uint8_t eid8     = spi_rx_buf_dma[4];
    uint8_t eid0     = spi_rx_buf_dma[5];
    uint8_t dlc_byte = spi_rx_buf_dma[6];
    uint8_t dlc      = dlc_byte & 0x0F;
    bool    rtr      = (dlc_byte & 0x40) != 0;
    bool    extended = (sidl & 0x08) != 0;

    if (extended) {
        if (!rtr && dlc >= 8) {
            uint32_t sid = ((uint32_t)sidh << 3) | (sidl >> 5);
            uint32_t eid = ((uint32_t)(sidl & 0x07) << 15)
                         | ((uint32_t)eid8 << 7)
                         | (eid0 & 0x7F);
            uint32_t id29 = (sid << 18) | eid;
            handle_ext_frame(id29, &spi_rx_buf_dma[7], dlc);
        }
        mcp2515_modify_reg(MCP_CANINTF, 0x01, 0x00);
        return;
    }

    if (dlc < 6) {
        mcp2515_modify_reg(MCP_CANINTF, 0x01, 0x00);
        return;
    }

    can_frame_t frame;
    frame.dlc = dlc;
    frame.can_id = (sidh << 3) | (sidl >> 5);
    memcpy(frame.data, &spi_rx_buf_dma[7], 8);
    update_battery_from_can(&frame);
    mcp2515_modify_reg(MCP_CANINTF, 0x01, 0x00);
}

void task_can_bus(void *pvParameters) {
    ESP_LOGI(TAG_CAN, "CAN Task Started");
    spi_tx_buf_dma = heap_caps_malloc(32, MALLOC_CAP_DMA);
    spi_rx_buf_dma = heap_caps_malloc(32, MALLOC_CAP_DMA);
    if (!spi_tx_buf_dma || !spi_rx_buf_dma) {
        ESP_LOGE(TAG_CAN, "DMA malloc failed");
        vTaskDelete(NULL); return;
    }
    spi_bus_config_t buscfg = {
        .miso_io_num = PIN_NUM_MISO, .mosi_io_num = PIN_NUM_MOSI,
        .sclk_io_num = PIN_NUM_CLK, .quadwp_io_num = -1,
        .quadhd_io_num = -1, .max_transfer_sz = 32
    };
    spi_device_interface_config_t devcfg = {
        .clock_speed_hz = 2 * 1000 * 1000, .mode = 0,
        .spics_io_num = PIN_NUM_CS, .queue_size = 7,
    };
    ESP_ERROR_CHECK(spi_bus_initialize(SPI2_HOST, &buscfg, SPI_DMA_CH_AUTO));
    ESP_ERROR_CHECK(spi_bus_add_device(SPI2_HOST, &devcfg, &spi));

    mcp2515_reset();
    mcp2515_write_reg(MCP_CANCTRL, 0x80);
    mcp2515_write_reg(MCP_CNF1, 0x00);
    mcp2515_write_reg(MCP_CNF2, 0x90);
    mcp2515_write_reg(MCP_CNF3, 0x02);
    mcp2515_write_reg(0x60, 0x60);
    mcp2515_modify_reg(MCP_CANCTRL, 0xE0, 0x00);

    TickType_t last_tx_time = 0;
    const TickType_t tx_interval = pdMS_TO_TICKS(1000);
    const uint8_t keep_alive_data[8] = {0};
    esp_task_wdt_add(NULL);

    while (1) {
        esp_task_wdt_reset();
        uint8_t intf = mcp2515_read_reg(MCP_CANINTF);
        uint8_t safety = 0;
        while ((intf & 0x01) != 0) {
            esp_task_wdt_reset();
            mcp2515_read_and_process();
            intf = mcp2515_read_reg(MCP_CANINTF);
            if (++safety >= 64) {
                mcp2515_modify_reg(MCP_CANINTF, 0x01, 0x00);
                break;
            }
        }
        TickType_t now = xTaskGetTickCount();
        if ((now - last_tx_time) >= tx_interval) {
            mcp2515_send_frame(0x305, keep_alive_data, 8);
            last_tx_time = now;
            BatteryState tmp;
            bool fresh = battery_snapshot(&tmp);
            if (fresh != s_can_fresh_logged) {
                s_can_fresh_logged = fresh;
                if (fresh) ESP_LOGI(TAG_CAN, "CAN-данные батареи получены");
                else ESP_LOGW(TAG_CAN, "CAN-данные отсутствуют/устарели: лимиты тока = 0");
            }
        }
        vTaskDelay(pdMS_TO_TICKS(10));
    }
}

// ============================================================================
//                           RS485 PROXY
// ============================================================================

uint16_t calculate_length_field(int len) {
    uint16_t lenid = len & 0x0FFF;
    uint8_t sum = ((lenid >> 8) & 0x0F) + ((lenid >> 4) & 0x0F) + (lenid & 0x0F);
    uint8_t rem = sum % 16;
    uint8_t lchk = ((~rem) & 0x0F) + 1;
    return ((lchk & 0x0F) << 12) | lenid;
}

void calculate_and_append_chksum(char* buffer) {
    long sum = 0;
    char* ptr = buffer + 1;
    while (*ptr) { sum += *ptr; ptr++; }
    uint16_t chk = ((sum % 65536) ^ 0xFFFF) + 1;
    char s[6];
    snprintf(s, sizeof(s), "%04X", chk);
    strcat(buffer, s);
}

void get_response_63H(char* output_buffer, size_t buf_size, const BatteryState* state) {
    char info_data[128];
    snprintf(info_data, sizeof(info_data), "%04lX%04lX%04X%04X%02X",
             (unsigned long)state->charge_vol_limit,
             (unsigned long)state->discharge_vol_limit,
             (uint16_t)state->max_chg_current,
             (uint16_t)state->max_dis_current,
             state->status);
    int info_len = strlen(info_data);
    uint16_t lf = calculate_length_field(info_len);
    snprintf(output_buffer, buf_size, "%c%s%s%s%s%04X%s",
             SOI, VER, ADR, CID1, RTN_NORMAL, lf, info_data);
    calculate_and_append_chksum(output_buffer);
    int len = strlen(output_buffer);
    if (len < buf_size - 2) { output_buffer[len] = EOI; output_buffer[len+1] = '\0'; }
}

void get_response_92H(char* output_buffer, size_t buf_size, const BatteryState* state) {
    char info_data[128];
    snprintf(info_data, sizeof(info_data), "02%04lX%04lX%04X%04X%02X",
             (unsigned long)state->charge_vol_limit,
             (unsigned long)state->discharge_vol_limit,
             (uint16_t)state->max_chg_current,
             (uint16_t)state->max_dis_current,
             state->status);
    int info_len = strlen(info_data);
    uint16_t lf = calculate_length_field(info_len);
    snprintf(output_buffer, buf_size, "%c%s%s%s%s%04X%s",
             SOI, VER, ADR, CID1, RTN_NORMAL, lf, info_data);
    calculate_and_append_chksum(output_buffer);
    int len = strlen(output_buffer);
    if (len < buf_size - 2) { output_buffer[len] = EOI; output_buffer[len+1] = '\0'; }
}

void get_response_61H(char* output_buffer, size_t buf_size, const BatteryState* state) {
    char info_data[512];
    uint16_t total_capacity;
    int16_t safe_dis_current = abs(state->max_dis_current);
    if (safe_dis_current > 0) total_capacity = (uint16_t)(safe_dis_current / 5);
    else total_capacity = BAT_CAPACITY_FALLBACK_AH;
    uint16_t remain_capacity = (total_capacity * state->soc) / 100;

    snprintf(info_data, sizeof(info_data),
             "%04X%04X%02X%04X%04X%02X%02X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X%04X",
             state->voltage, (uint16_t)state->current, state->soc,
             remain_capacity, total_capacity, state->avg_soh, state->min_soh,
             state->cell_max, state->cell_max_module,
             state->cell_min, state->cell_min_module,
             to_deci_kelvin(state->temp_cell_avg),
             to_deci_kelvin(state->temp_cell_max),
             to_deci_kelvin(state->temp_cell_max_module),
             to_deci_kelvin(state->temp_cell_min),
             to_deci_kelvin(state->temp_cell_min_module),
             to_deci_kelvin(state->temp_cell_avg),
             to_deci_kelvin(state->temp_cell_max),
             to_deci_kelvin(state->temp_cell_max_module),
             to_deci_kelvin(state->temp_cell_min),
             to_deci_kelvin(state->temp_cell_min_module),
             to_deci_kelvin(state->temp_bms_avg),
             to_deci_kelvin(state->temp_bms_max),
             to_deci_kelvin(state->temp_bms_max_module),
             to_deci_kelvin(state->temp_bms_min),
             to_deci_kelvin(state->temp_bms_min_module));
    int info_len = strlen(info_data);
    uint16_t lf = calculate_length_field(info_len);
    snprintf(output_buffer, buf_size, "%c%s%s%s%s%04X%s",
             SOI, VER, ADR, CID1, RTN_NORMAL, lf, info_data);
    calculate_and_append_chksum(output_buffer);
    int len = strlen(output_buffer);
    if (len < buf_size - 2) { output_buffer[len] = EOI; output_buffer[len+1] = '\0'; }
}

void get_response_42H(char* output_buffer, size_t buf_size, const BatteryState* state) {
    char info_data[256];
    int pos = 0;
    pos += snprintf(info_data + pos, sizeof(info_data) - pos, "00020F");

    bool use_real = (state->cells_covered >= PACK_USED_THRESHOLD);
    uint16_t synth_base = state->cell_max ? state->cell_max : 3300;
    for (int i = 0; i < CELLS_PER_PACK; i++) {
        uint16_t mv;
        if (use_real) mv = state->cell_mv[i];
        else {
            int16_t delta = ((i * 7) % 5) - 2;
            mv = (uint16_t)(synth_base + delta);
        }
        pos += snprintf(info_data + pos, sizeof(info_data) - pos, "%04X", mv);
    }
    pos += snprintf(info_data + pos, sizeof(info_data) - pos, "050B");

    uint16_t t_deci_k = to_deci_kelvin(state->temp_cell_avg);
    for (int i = 0; i < 4; i++) {
        pos += snprintf(info_data + pos, sizeof(info_data) - pos, "%02X%02X",
                        t_deci_k & 0xFF, (t_deci_k >> 8) & 0xFF);
    }
    uint16_t pack_v;
    if (use_real && state->pack_v_mv > 0) pack_v = state->pack_v_mv;
    else pack_v = (uint16_t)(state->voltage * 10);
    pos += snprintf(info_data + pos, sizeof(info_data) - pos,
                    "B0FFE2C288A60402%04X005F", pack_v);
    int info_len = strlen(info_data);
    uint16_t lf = calculate_length_field(info_len);
    snprintf(output_buffer, buf_size, "%c%s%s%s%s%04X%s",
             SOI, VER, ADR, CID1, RTN_NORMAL, lf, info_data);
    calculate_and_append_chksum(output_buffer);
    int len = strlen(output_buffer);
    if (len < buf_size - 2) { output_buffer[len] = EOI; output_buffer[len+1] = '\0'; }
}

void task_rs485_proxy(void *pvParameters) {
    ESP_LOGI(TAG_RS485, "RS485 Task Started");
    uart_config_t cfg = {
        .baud_rate = BAUDRATE, .data_bits = UART_DATA_8_BITS,
        .parity = UART_PARITY_DISABLE, .stop_bits = UART_STOP_BITS_1,
        .flow_ctrl = UART_HW_FLOWCTRL_DISABLE, .source_clk = UART_SCLK_DEFAULT,
    };
    uart_param_config(SERIAL_PORT, &cfg);
    uart_set_pin(SERIAL_PORT, TX_PIN, RX_PIN, UART_PIN_NO_CHANGE, UART_PIN_NO_CHANGE);
    uart_driver_install(SERIAL_PORT, 2048, 2048, 0, NULL, 0);
    uart_set_mode(SERIAL_PORT, UART_MODE_UART);

    char rx_buf[1024];
    int rx_idx = 0;
    char tx_buf[1024];
    BatteryState local_bat;
    esp_task_wdt_add(NULL);
    bool link_ok_logged = true;
    TickType_t last_link_check = 0;

    while (1) {
        esp_task_wdt_reset();
        TickType_t now_t = xTaskGetTickCount();
        if ((TickType_t)(now_t - last_link_check) >= pdMS_TO_TICKS(1000)) {
            last_link_check = now_t;
            uint64_t silence_ms = rs485_silence_ms();
            bool link_ok = silence_ms <= RS485_LINK_TIMEOUT_MS;
            if (link_ok != link_ok_logged) {
                link_ok_logged = link_ok;
                if (link_ok) ESP_LOGI(TAG_RS485, "Обмен по RS485 восстановлен");
                else ESP_LOGW(TAG_RS485, "Нет обмена по RS485 более %d с: rs485_ok = 0",
                              RS485_LINK_TIMEOUT_MS / 1000);
            }
        }

        uint8_t byte;
        int len = uart_read_bytes(SERIAL_PORT, &byte, 1, pdMS_TO_TICKS(10));
        if (len > 0) {
            if (byte == SOI) rx_idx = 0;
            if (rx_idx < 1023) rx_buf[rx_idx++] = byte;

            if (byte == EOI) {
                rx_buf[rx_idx] = '\0';
                if (rx_idx < 9) { rx_idx = 0; continue; }
                if (rx_buf[3] != ADR[0] || rx_buf[4] != ADR[1]) {
                    rx_idx = 0; continue;
                }
                battery_snapshot(&local_bat);
                char cid2[3] = {rx_buf[7], rx_buf[8], '\0'};
                int handled = 0;
                if      (strcmp(cid2, "61") == 0) { get_response_61H(tx_buf, sizeof(tx_buf), &local_bat); handled = 1; }
                else if (strcmp(cid2, "92") == 0) { get_response_92H(tx_buf, sizeof(tx_buf), &local_bat); handled = 1; }
                else if (strcmp(cid2, "63") == 0) { get_response_63H(tx_buf, sizeof(tx_buf), &local_bat); handled = 1; }
                else if (strcmp(cid2, "42") == 0) { get_response_42H(tx_buf, sizeof(tx_buf), &local_bat); handled = 1; }
                if (handled) {
                    uart_write_bytes(SERIAL_PORT, tx_buf, strlen(tx_buf));
                    s_last_rs485_tick = xTaskGetTickCount();
                    s_rs485_seen = true;
                }
                rx_idx = 0;
            }
        }
    }
}

// ============================================================================
//                           WI-FI и MQTT
// ============================================================================

static void wifi_reconnect_timer_cb(void *arg) {
    (void)arg;
    s_retry_num = 0;
    ESP_LOGI(TAG_WIFI, "Повторная попытка Wi-Fi после паузы");
    esp_wifi_connect();
}

static void wifi_event_handler(void* arg, esp_event_base_t event_base,
                               int32_t event_id, void* event_data) {
    if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
        esp_wifi_connect();
    } else if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_DISCONNECTED) {
        s_sta_has_ip = false;
        if (s_retry_num < WIFI_MAX_RETRY) {
            esp_wifi_connect(); s_retry_num++;
            ESP_LOGW(TAG_WIFI, "Попытка переподключения (%d/%d)...", s_retry_num, WIFI_MAX_RETRY);
        } else {
            ESP_LOGE(TAG_WIFI, "Не удалось подключиться. Пауза 30 с...");
            if (s_wifi_reconnect_timer) {
                esp_timer_stop(s_wifi_reconnect_timer);
                esp_timer_start_once(s_wifi_reconnect_timer, 30ULL * 1000 * 1000);
            }
        }
    } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
        ip_event_got_ip_t* event = (ip_event_got_ip_t*) event_data;
        ESP_LOGI(TAG_WIFI, "Wi-Fi подключен! IP: " IPSTR, IP2STR(&event->ip_info.ip));
        s_sta_has_ip = true; s_retry_num = 0;
        if (s_wifi_reconnect_timer) esp_timer_stop(s_wifi_reconnect_timer);
    }
}

void wifi_init_sta(void) {
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    esp_netif_create_default_wifi_sta();
    const esp_timer_create_args_t timer_args = {
        .callback = &wifi_reconnect_timer_cb, .name = "wifi_reconnect"
    };
    ESP_ERROR_CHECK(esp_timer_create(&timer_args, &s_wifi_reconnect_timer));
    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));
    esp_event_handler_instance_t inst1, inst2;
    ESP_ERROR_CHECK(esp_event_handler_instance_register(WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL, &inst1));
    ESP_ERROR_CHECK(esp_event_handler_instance_register(IP_EVENT, IP_EVENT_STA_GOT_IP, &wifi_event_handler, NULL, &inst2));
    wifi_config_t wifi_config = { .sta = { .ssid = WIFI_SSID, .password = WIFI_PASS,
                                            .threshold.authmode = WIFI_AUTH_WPA2_PSK } };
    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
    ESP_ERROR_CHECK(esp_wifi_start());
    ESP_LOGI(TAG_WIFI, "Wi-Fi инициализирован в фоновом режиме.");
}

// --- Discovery для базовых сенсоров + reboot switch ---
static void publish_ha_discovery(esp_mqtt_client_handle_t client) {
    char topic[128], payload[512];
    typedef struct { const char *id, *name, *dc, *unit, *key; } ha_t;
    const ha_t sensors[] = {
        {"voltage", "Battery Voltage", "voltage", "V", "voltage"},
        {"current", "Battery Current", "current", "A", "current"},
        {"soc", "Battery SOC", "battery", "%", "soc"},
        {"soh", "Battery SOH", "battery", "%", "soh"},
        {"temp_avg", "Battery Temp Avg", "temperature", "°C", "temp_avg_c"},
        {"lim_chg_v", "Charge Voltage Limit", "voltage", "V", "lim_chg_v"},
        {"max_chg_a", "Max Charge Current", "current", "A", "max_chg_a"},
        {"max_dis_a", "Max Discharge Current", "current", "A", "max_dis_a"}
    };
    int n = sizeof(sensors) / sizeof(sensors[0]);
    for (int i = 0; i < n; i++) {
        snprintf(topic, sizeof(topic), "%s/sensor/%s/%s/config", HA_DISCOVERY_PREFIX, HA_NODE_ID, sensors[i].id);
        snprintf(payload, sizeof(payload),
            "{\"name\":\"%s\",\"state_topic\":\"%s\",\"unit_of_measurement\":\"%s\","
            "\"device_class\":\"%s\",\"state_class\":\"measurement\","
            "\"value_template\":\"{{ value_json.%s }}\",\"unique_id\":\"%s_%s\",%s}",
            sensors[i].name, MQTT_TOPIC, sensors[i].unit, sensors[i].dc,
            sensors[i].key, HA_NODE_ID, sensors[i].id, HA_DEVICE_DICT);
        if (!s_mqtt_connected) break;
        esp_mqtt_client_publish(client, topic, payload, 0, 1, 1);
        esp_task_wdt_reset();
        vTaskDelay(pdMS_TO_TICKS(50));
    }
    if (s_mqtt_connected) {
        snprintf(topic, sizeof(topic), "%s/switch/%s/reboot/config", HA_DISCOVERY_PREFIX, HA_NODE_ID);
        snprintf(payload, sizeof(payload),
            "{\"name\":\"Reboot\",\"command_topic\":\"%s\",\"state_topic\":\"%s\","
            "\"payload_on\":\"ON\",\"payload_off\":\"OFF\",\"optimistic\":true,"
            "\"icon\":\"mdi:restart\",\"unique_id\":\"%s_reboot\",%s}",
            MQTT_TOPIC_REBOOT_SET, MQTT_TOPIC_REBOOT_STATE, HA_NODE_ID, HA_DEVICE_DICT);
        esp_mqtt_client_publish(client, topic, payload, 0, 1, 1);
        esp_task_wdt_reset();
        vTaskDelay(pdMS_TO_TICKS(50));
        esp_mqtt_client_publish(client, MQTT_TOPIC_REBOOT_STATE, "OFF", 0, 0, 1);
    }
    ESP_LOGI(TAG_MQTT, "HA Discovery messages published!");
}

// --- Discovery для сенсора пака (напряжение + атрибуты с ячейками) ---
static void publish_pack_discovery(esp_mqtt_client_handle_t client, int ps, int page) {
    char topic[128], payload[768];
    const char *page_str = page ? "HI" : "LO";

    // 1. Сенсор напряжения пака (main state)
    snprintf(topic, sizeof(topic), "%s/sensor/%s/pack_%02X_%s_voltage/config",
             HA_DISCOVERY_PREFIX, HA_NODE_ID, ps, page_str);
    snprintf(payload, sizeof(payload),
        "{"
        "\"name\":\"Pack %02X %s Voltage\","
        "\"state_topic\":\"%s\","
        "\"unit_of_measurement\":\"V\","
        "\"device_class\":\"voltage\","
        "\"state_class\":\"measurement\","
        "\"value_template\":\"{{ value_json.packs | selectattr('ps','eq',%d) | selectattr('page','eq',%d) | map(attribute='v_mv') | first | default(0) | float / 1000 }}\","
        "\"json_attributes_topic\":\"%s\","
        "\"json_attributes_template\":\"{{ (value_json.packs | selectattr('ps','eq',%d) | selectattr('page','eq',%d) | list | first) | default({}) | tojson }}\","
        "\"unique_id\":\"%s_pack_%02X_%s\","
        "%s"
        "}",
        ps, page_str,
        MQTT_TOPIC,
        ps, page,
        MQTT_TOPIC,
        ps, page,
        HA_NODE_ID, ps, page_str,
        HA_DEVICE_DICT);
    if (s_mqtt_connected) {
        esp_mqtt_client_publish(client, topic, payload, 0, 1, 1);
        esp_task_wdt_reset();
        vTaskDelay(pdMS_TO_TICKS(20));
    }

    // 2. Сенсор минимальной ячейки пака
    snprintf(topic, sizeof(topic), "%s/sensor/%s/pack_%02X_%s_cmin/config",
             HA_DISCOVERY_PREFIX, HA_NODE_ID, ps, page_str);
    snprintf(payload, sizeof(payload),
        "{"
        "\"name\":\"Pack %02X %s Cell Min\","
        "\"state_topic\":\"%s\","
        "\"unit_of_measurement\":\"mV\","
        "\"state_class\":\"measurement\","
        "\"value_template\":\"{{ value_json.packs | selectattr('ps','eq',%d) | selectattr('page','eq',%d) | map(attribute='cmin') | first | default(0) }}\","
        "\"unique_id\":\"%s_pack_%02X_%s_cmin\","
        "%s"
        "}",
        ps, page_str,
        MQTT_TOPIC, ps, page,
        HA_NODE_ID, ps, page_str,
        HA_DEVICE_DICT);
    if (s_mqtt_connected) {
        esp_mqtt_client_publish(client, topic, payload, 0, 1, 1);
        esp_task_wdt_reset();
        vTaskDelay(pdMS_TO_TICKS(20));
    }

    // 3. Сенсор максимальной ячейки пака
    snprintf(topic, sizeof(topic), "%s/sensor/%s/pack_%02X_%s_cmax/config",
             HA_DISCOVERY_PREFIX, HA_NODE_ID, ps, page_str);
    snprintf(payload, sizeof(payload),
        "{"
        "\"name\":\"Pack %02X %s Cell Max\","
        "\"state_topic\":\"%s\","
        "\"unit_of_measurement\":\"mV\","
        "\"state_class\":\"measurement\","
        "\"value_template\":\"{{ value_json.packs | selectattr('ps','eq',%d) | selectattr('page','eq',%d) | map(attribute='cmax') | first | default(0) }}\","
        "\"unique_id\":\"%s_pack_%02X_%s_cmax\","
        "%s"
        "}",
        ps, page_str,
        MQTT_TOPIC, ps, page,
        HA_NODE_ID, ps, page_str,
        HA_DEVICE_DICT);
    if (s_mqtt_connected) {
        esp_mqtt_client_publish(client, topic, payload, 0, 1, 1);
        esp_task_wdt_reset();
        vTaskDelay(pdMS_TO_TICKS(20));
    }
    ESP_LOGI(TAG_MQTT, "Pack %02X %s discovery published", ps, page_str);
}

// --- Форматирование JSON для одного пака ---
static int format_pack_json(char *buf, size_t size, const pack_info_t *p, bool first) {
    int n = snprintf(buf, size,
        "%s{\"ps\":%u,\"page\":%u,\"v_mv\":%u,\"v\":%.2f,"
        "\"cmin\":%u,\"cmax\":%u,\"covered\":%u,\"cells\":[",
        first ? "" : ",",
        p->ps, p->page, p->v_mv, p->v_mv / 1000.0,
        p->cmin, p->cmax, p->covered);
    if (n < 0 || (size_t)n >= size) return -1;
    int off = n;
    for (int j = 0; j < CELLS_PER_PACK; j++) {
        n = snprintf(buf + off, size - off, "%s%u", j > 0 ? "," : "", p->cells[j]);
        if (n < 0 || (size_t)(off + n) >= size) return -1;
        off += n;
    }
    n = snprintf(buf + off, size - off, "]}");
    if (n < 0 || (size_t)(off + n) >= size) return -1;
    return off + n;
}

static void mqtt_event_handler(void *handler_args, esp_event_base_t base,
                               int32_t event_id, void *event_data) {
    (void)handler_args; (void)base;
    esp_mqtt_event_handle_t event = event_data;
    switch ((esp_mqtt_event_id_t)event_id) {
        case MQTT_EVENT_CONNECTED:
            ESP_LOGI(TAG_MQTT, "MQTT Connected");
            s_mqtt_connected = true;
            s_need_ha_discovery = true;
            // Сброс флагов discovery паков — при реконнекте переопубликуем
            memset(s_pack_disc_published, 0, sizeof(s_pack_disc_published));
            esp_mqtt_client_subscribe(event->client, MQTT_TOPIC_REBOOT_SET, 1);
            break;
        case MQTT_EVENT_DISCONNECTED:
            ESP_LOGW(TAG_MQTT, "MQTT Disconnected");
            s_mqtt_connected = false;
            break;
        case MQTT_EVENT_DATA:
            if (event->topic_len == (int)strlen(MQTT_TOPIC_REBOOT_SET) &&
                memcmp(event->topic, MQTT_TOPIC_REBOOT_SET, event->topic_len) == 0) {
                if (event->data_len >= 2 && memcmp(event->data, "ON", 2) == 0) {
                    ESP_LOGW(TAG_MQTT, "Получена команда перезагрузки");
                    s_reboot_requested = true;
                }
            }
            break;
        case MQTT_EVENT_ERROR:
            ESP_LOGE(TAG_MQTT, "MQTT Error");
            s_mqtt_connected = false;
            break;
        default: break;
    }
}

void task_mqtt_publisher(void *pvParameters) {
    ESP_LOGI(TAG_MQTT, "MQTT Task Started");
    esp_task_wdt_add(NULL);
    while (!s_sta_has_ip) { esp_task_wdt_reset(); vTaskDelay(pdMS_TO_TICKS(500)); }

    esp_mqtt_client_config_t mqtt_cfg = {
        .broker.address.uri = MQTT_BROKER_URI,
        .credentials.username = MQTT_USER,
        .credentials.authentication.password = MQTT_PASS,
        .network.timeout_ms = 4000,
        .network.reconnect_timeout_ms = 5000
    };
    esp_mqtt_client_handle_t client = esp_mqtt_client_init(&mqtt_cfg);
    esp_mqtt_client_register_event(client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
    esp_mqtt_client_start(client);

    char json_payload[2048];
    BatteryState local_bat;
    pack_info_t packs[MAX_PS_VALUE * 2];
    TickType_t last_pub = 0;

    while (1) {
        esp_task_wdt_reset();
        if (s_reboot_requested) {
            s_reboot_requested = false;
            ESP_LOGW(TAG_MQTT, "Перезагрузка по команде из MQTT...");
            if (s_mqtt_connected)
                esp_mqtt_client_publish(client, MQTT_TOPIC_REBOOT_STATE, "OFF", 0, 1, 1);
            vTaskDelay(pdMS_TO_TICKS(500));
            esp_restart();
        }
        if (s_need_ha_discovery) {
            s_need_ha_discovery = false;
            publish_ha_discovery(client);
        }

        TickType_t now = xTaskGetTickCount();
        if ((now - last_pub) >= pdMS_TO_TICKS(5000)) {
            last_pub = now;

            bool can_ok = battery_snapshot(&local_bat);
            bool rs485_ok = rs485_silence_ms() <= RS485_LINK_TIMEOUT_MS;
            int n_packs = get_all_packs(packs, MAX_PS_VALUE * 2);

            // Discovery для новых паков (появились впервые за сессию)
            if (s_mqtt_connected) {
                for (int i = 0; i < n_packs; i++) {
                    int ps = packs[i].ps, pg = packs[i].page;
                    if (!s_pack_disc_published[ps][pg]) {
                        s_pack_disc_published[ps][pg] = true;
                        publish_pack_discovery(client, ps, pg);
                    }
                }
            }

            // Формирование JSON
            char *p = json_payload;
            int remaining = sizeof(json_payload);
            int written = snprintf(p, remaining,
                "{\"voltage\":%.2f,\"current\":%.1f,\"soc\":%d,\"soh\":%d,"
                "\"cell_max_mv\":%d,\"cell_min_mv\":%d,\"temp_avg_c\":%.1f,"
                "\"lim_chg_v\":%.2f,\"lim_dis_v\":%.2f,\"max_chg_a\":%.1f,"
                "\"max_dis_a\":%.1f,\"can_ok\":%d,\"rs485_ok\":%d,"
                "\"pack_count\":%d,\"packs\":[",
                local_bat.voltage / 100.0, -(local_bat.current / 10.0),
                local_bat.soc, local_bat.avg_soh,
                local_bat.cell_max, local_bat.cell_min,
                local_bat.temp_cell_avg / 10.0,
                local_bat.charge_vol_limit / 1000.0,
                local_bat.discharge_vol_limit / 1000.0,
                local_bat.max_chg_current / 10.0,
                abs(local_bat.max_dis_current) / 10.0,
                can_ok ? 1 : 0, rs485_ok ? 1 : 0,
                n_packs);
            if (written < 0 || written >= remaining) written = 0;
            p += written; remaining -= written;

            for (int i = 0; i < n_packs && remaining > 64; i++) {
                int n = format_pack_json(p, remaining, &packs[i], i == 0);
                if (n < 0) break;
                p += n; remaining -= n;
            }
            snprintf(p, remaining, "]}");

            if (s_mqtt_connected) {
                esp_mqtt_client_publish(client, MQTT_TOPIC, json_payload, 0, 0, 0);
            }
        }
        vTaskDelay(pdMS_TO_TICKS(100));
    }
}

// ============================================================================
//                           MAIN
// ============================================================================

void app_main() {
    batMutex = xSemaphoreCreateMutex();
    esp_task_wdt_config_t twdt_config = {
        .timeout_ms = 10000,
        .idle_core_mask = (1 << portNUM_PROCESSORS) - 1,
        .trigger_panic = true,
    };
    esp_task_wdt_reconfigure(&twdt_config);

    bat.voltage = 4800;
    bat.soc = 50;
    bat.charge_vol_limit = 52000;
    bat.discharge_vol_limit = 46000;
    bat.max_chg_current = 0;
    bat.status = 0;

    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ret = nvs_flash_init();
    }
    ESP_ERROR_CHECK(ret);

    xTaskCreatePinnedToCore(task_can_bus, "CAN_TASK", 4096, NULL, 5, NULL, 1);
    xTaskCreatePinnedToCore(task_rs485_proxy, "RS485_TASK", 8192, NULL, 5, NULL, 0);

    wifi_init_sta();
    xTaskCreatePinnedToCore(task_mqtt_publisher, "MQTT_TASK", 6144, NULL, 2, NULL, tskNO_AFFINITY);
}
