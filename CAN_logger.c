// CAN_logger— sniffer с декодированием:


#include <stdio.h>
#include <string.h>
#include <stdint.h>
#include <stdbool.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
#include "freertos/semphr.h"
#include "driver/spi_master.h"
#include "esp_log.h"
#include "esp_timer.h"

#define PIN_NUM_MISO 19
#define PIN_NUM_MOSI 23
#define PIN_NUM_CLK  18
#define PIN_NUM_CS   5

#define MCP_READ        0x03
#define MCP_WRITE       0x02
#define MCP_BITMOD      0x05
#define MCP_RESET       0xC0
#define MCP_RTS_TX0     0x81
#define MCP_CANSTAT     0x0E
#define MCP_CANCTRL     0x0F
#define MCP_CNF3        0x28
#define MCP_CNF2        0x29
#define MCP_CNF1        0x2A
#define MCP_CANINTF     0x2C
#define MCP_EFLG        0x2D
#define MCP_TXB0CTRL    0x30
#define MCP_TXB0SIDH    0x31
#define MCP_TXB0SIDL    0x32
#define MCP_TXB0EID8    0x33
#define MCP_TXB0EID0    0x34
#define MCP_TXB0DLC     0x35
#define MCP_TXB0D0      0x36
#define MCP_RXB0CTRL    0x60
#define MCP_RXB0SIDH    0x61
#define MCP_RXB1CTRL    0x70
#define MCP_RXB1SIDH    0x71

// 
#define MAX_PS_SLOTS        8
#define MAX_CELLS           15
#define VERBOSE_STD_DECODED 1
#define VERBOSE_STD_RAW     0
#define VERBOSE_CELLS       1
#define DUMP_PERIOD_MS      5000
#define STALE_MS            15000
#define FRAME_QUEUE_SIZE    256
#define CAN_RX_TASK_PRIO    15
#define CAN_PRINT_TASK_PRIO 5

// Мультимодульный режим (3+ B4850 в параллель): page-бит в SA = селектор
// модуля (LO = один модуль, HI = другой), а не банк ячеек 0-7 / 8-14.
// 0 = оригинал (HI/LO), 1 = slot1/slot2.
#define MULTI_MODULE_PAGE_AS_SLOT 1

static const char *TAG = "CAN_LOG";

static const char *page_label(uint8_t page) {
#if MULTI_MODULE_PAGE_AS_SLOT
    return page ? "slot2" : "slot1";
#else
    return page ? "HI" : "LO";
#endif
}

spi_device_handle_t spi = NULL;
static uint8_t tx_buf[32];
static uint8_t rx_buf[32];

static SemaphoreHandle_t spi_mutex = NULL;

// ===== Межзадачная очередь фреймов =====
typedef struct {
    uint32_t id;
    uint32_t ts_ms;
    uint8_t  dlc;
    bool     extended;
    uint8_t  data[8];
} can_frame_t;

static QueueHandle_t frame_queue = NULL;
static uint32_t frame_queue_drops = 0;

// ===== Extended-frame state =====
typedef struct {
    uint16_t cells[MAX_CELLS];
    bool     cell_valid[MAX_CELLS];
    uint32_t cell_last_ms[MAX_CELLS];
    uint16_t cell_calc_min_mv;
    uint16_t cell_calc_max_mv;
    bool     cell_calc_valid;
    uint16_t cell_fresh_min_mv;
    uint16_t cell_fresh_max_mv;
    bool     cell_fresh_valid;
    uint16_t pack_mv;
    bool     pack_valid;
    uint16_t cell_min_mv;
    bool     cell_min_valid;
    uint16_t ext_summary_f3;
    bool     ext_summary_f3_valid;
    uint32_t frames;
    uint32_t last_ms;
} channel_state_t;

static channel_state_t chan[MAX_PS_SLOTS][2];

// ===== Pylon + vendor standard-frame state =====
typedef struct {
    uint16_t charge_voltage_limit_0_1v;
    int16_t  charge_current_limit_0_1a;
    int16_t  discharge_current_limit_0_1a;
    uint16_t discharge_voltage_limit_0_1v;
    bool     limits_valid;

    uint16_t soc_pct;
    uint16_t soh_pct;
    bool     soc_valid;

    uint16_t avg_module_voltage_0_01v;
    int16_t  total_current_0_1a;
    int16_t  avg_cell_temp_0_1c;
    bool     analog_valid;

    uint8_t  protect0;
    uint8_t  protect1;
    uint8_t  alarm2;
    uint8_t  alarm3;
    uint8_t  module_count;
    char     manufacturer[3];
    bool     alarm_valid;

    uint8_t  bms_request;
    bool     request_valid;

    char     brand[6];
    bool     brand_valid;

    uint8_t  custom0;
    uint8_t  custom1;
    bool     custom_valid;

    uint8_t  ext_alarm[4];
    bool     ext_alarm_valid;

    uint16_t modules_online;
    uint16_t modules_charge_blocked;
    uint16_t modules_discharge_blocked;
    uint16_t modules_offline;
    bool     module_status_valid;

    uint16_t min_cell_voltage_mv;
    uint16_t max_cell_voltage_mv;
    uint16_t min_cell_temp_k;
    uint16_t max_cell_temp_k;
    bool     minmax_valid;

    char     addr_min_v[9];
    char     addr_max_v[9];
    char     addr_min_t[9];
    char     addr_max_t[9];
    bool     addr_valid;

    uint32_t total_capacity_ah;
    bool     capacity_valid;

    char     model_name[17];
    bool     model_valid;

    uint16_t fw_version;
    uint16_t capacity_ah_from_35f;
    bool     fw_valid;

    uint16_t soc_vendor;
    uint16_t cell_count_vendor;
    uint16_t temp_sensor_count_vendor;
    uint16_t capacity_ah_vendor;
    bool     vendor70d_valid;

    char     last_brand[6];
    bool     last_brand_valid;
    char     last_model_full[17];
    bool     last_model_full_valid;
    uint16_t last_fw_35f;
    uint16_t last_cap_35f;
    bool     last_fw_35f_valid;
    uint8_t  last_30f[8];
    bool     last_30f_valid;

    uint32_t cnt_351, cnt_355, cnt_356, cnt_359, cnt_35C, cnt_35E;
    uint32_t cnt_350, cnt_35A, cnt_372, cnt_373, cnt_379;
    uint32_t cnt_370, cnt_371, cnt_35F, cnt_70D, cnt_30F;
    uint32_t cnt_other;
} pylon_state_t;

static pylon_state_t pylon;

static uint32_t total_ext = 0;
static uint32_t total_std = 0;
static uint32_t unknown_sa_count[128];

static volatile uint32_t overflow_rx0 = 0;
static volatile uint32_t overflow_rx1 = 0;
static volatile uint32_t errif_count  = 0;
static volatile uint32_t merrf_count  = 0;

static volatile uint32_t garbage_a1  = 0;
static volatile uint32_t garbage_351 = 0;
static volatile uint32_t garbage_355 = 0;
static volatile uint32_t garbage_356 = 0;

// ===== SPI =====
static void mcp_write(uint8_t reg, uint8_t val) {
    xSemaphoreTakeRecursive(spi_mutex, portMAX_DELAY);
    spi_transaction_t t = { .length = 24, .flags = SPI_TRANS_USE_TXDATA };
    t.tx_data[0] = MCP_WRITE;
    t.tx_data[1] = reg;
    t.tx_data[2] = val;
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));
    xSemaphoreGiveRecursive(spi_mutex);
}

static void mcp_modify(uint8_t reg, uint8_t mask, uint8_t val) {
    xSemaphoreTakeRecursive(spi_mutex, portMAX_DELAY);
    spi_transaction_t t = { .length = 32, .flags = SPI_TRANS_USE_TXDATA };
    t.tx_data[0] = MCP_BITMOD;
    t.tx_data[1] = reg;
    t.tx_data[2] = mask;
    t.tx_data[3] = val;
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));
    xSemaphoreGiveRecursive(spi_mutex);
}

static uint8_t mcp_read(uint8_t reg) {
    xSemaphoreTakeRecursive(spi_mutex, portMAX_DELAY);
    spi_transaction_t t = { .length = 24,
                            .flags = SPI_TRANS_USE_TXDATA | SPI_TRANS_USE_RXDATA };
    t.tx_data[0] = MCP_READ;
    t.tx_data[1] = reg;
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));
    uint8_t ret = t.rx_data[2];
    xSemaphoreGiveRecursive(spi_mutex);
    return ret;
}

static void mcp_reset(void) {
    xSemaphoreTakeRecursive(spi_mutex, portMAX_DELAY);
    spi_transaction_t t = { .length = 8, .flags = SPI_TRANS_USE_TXDATA };
    t.tx_data[0] = MCP_RESET;
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));
    xSemaphoreGiveRecursive(spi_mutex);
    vTaskDelay(pdMS_TO_TICKS(10));
}

// ===== Утилиты =====
static int ps_to_slot(uint8_t ps) {
    if (ps >= 0x08 && ps < 0x08 + MAX_PS_SLOTS) return ps - 0x08;
    return -1;
}

static void recompute_cells(channel_state_t *c, uint32_t now_ms) {
    uint16_t mn = 0xFFFF, mx = 0, f_mn = 0xFFFF, f_mx = 0;
    int n = 0, f_n = 0;
    for (int i = 0; i < MAX_CELLS; i++) {
        if (c->cell_valid[i]) {
            if (c->cells[i] < mn) mn = c->cells[i];
            if (c->cells[i] > mx) mx = c->cells[i];
            n++;
            if ((uint32_t)(now_ms - c->cell_last_ms[i]) <= STALE_MS) {
                if (c->cells[i] < f_mn) f_mn = c->cells[i];
                if (c->cells[i] > f_mx) f_mx = c->cells[i];
                f_n++;
            }
        }
    }
    if (n > 0) { c->cell_calc_min_mv = mn; c->cell_calc_max_mv = mx; c->cell_calc_valid = true; }
    else       { c->cell_calc_valid = false; }
    if (f_n > 0) { c->cell_fresh_min_mv = f_mn; c->cell_fresh_max_mv = f_mx; c->cell_fresh_valid = true; }
    else         { c->cell_fresh_valid = false; }
}

// ===== Декодер extended =====
static void handle_ext_frame(uint32_t id, const uint8_t *data, uint8_t dlc, uint32_t ms) {
    uint8_t sa = id & 0xFF;
    uint8_t ps = (id >> 8) & 0xFF;

    // Фильтр служебных кадров мастера: 0x84 heartbeat, 0x83 status/heartbeat.
    // Оба от PS=00, все данные нули — не несёт информации.
    if (ps == 0x00 && (sa == 0x84 || sa == 0x83)) return;
    if (dlc < 8) return;

    total_ext++;

    uint8_t sa_type = sa & 0x7F;
    uint8_t page    = (sa & 0x80) ? 1 : 0;
    int slot = ps_to_slot(ps);

    channel_state_t *ch = (slot >= 0) ? &chan[slot][page] : NULL;

    if (sa_type == 0x22) {
        uint16_t v1 = ((uint16_t)data[0] << 8) | data[1];
        uint8_t  i1 = data[2];
        uint16_t v2 = ((uint16_t)data[3] << 8) | data[4];
        uint8_t  i2 = data[5];
#if VERBOSE_CELLS
        printf("%6lu.%03lu PS=%02X SA=%02X %s CELLS [%2u]=%4umV [%2u]=%4umV\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               ps, sa, page_label(page),
               i1, v1, i2, v2);
#endif
        if (ch) {
            if (i1 < MAX_CELLS) {
                ch->cells[i1] = v1;
                ch->cell_valid[i1] = true;
                ch->cell_last_ms[i1] = ms;
            }
            if (i2 < MAX_CELLS) {
                ch->cells[i2] = v2;
                ch->cell_valid[i2] = true;
                ch->cell_last_ms[i2] = ms;
            }
            ch->frames++;
            ch->last_ms = ms;
        }
        return;
    }

    if (sa_type == 0x21) {
        uint16_t pack = ((uint16_t)data[0] << 8) | data[1];
        uint16_t f1   = ((uint16_t)data[2] << 8) | data[3];
        uint16_t cmin = ((uint16_t)data[4] << 8) | data[5];
        uint16_t f3   = ((uint16_t)data[6] << 8) | data[7];

        bool garbage =
            pack < 4000 || pack > 8000 ||
            cmin < 2000 || cmin > 4000 ||
            pack == 0xFFFF || cmin == 0xFFFF ||
            pack == 0x7FFF || cmin == 0x7FFF ||
            f1   == 0xFFFF || f3   == 0xFFFF ||
            f1   == 0x7FFF || f3   == 0x7FFF;

        if (garbage) {
            garbage_a1++;
            printf("%6lu.%03lu PS=%02X SA=%02X %s SUM GARBAGE ignored: "
                   "%02X %02X %02X %02X %02X %02X %02X %02X\n",
                   (unsigned long)(ms/1000), (unsigned long)(ms%1000),
                   ps, sa, page_label(page),
                   data[0], data[1], data[2], data[3],
                   data[4], data[5], data[6], data[7]);
            return;
        }

        printf("%6lu.%03lu PS=%02X SA=%02X %s SUM pack=%4u(%5.2fV) f1=%4u cmin=%4u f3=%4u\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               ps, sa, page_label(page),
               pack, pack / 100.0, f1, cmin, f3);
        if (ch) {
            ch->pack_mv = pack;
            ch->pack_valid = true;
            ch->cell_min_mv = cmin;
            ch->cell_min_valid = true;
            ch->ext_summary_f3 = f3;
            ch->ext_summary_f3_valid = true;
            ch->last_ms = ms;
        }
        return;
    }

    if (sa_type < 128) unknown_sa_count[sa_type]++;
    printf("%6lu.%03lu PS=%02X SA=%02X %s T%02X  %02X %02X %02X %02X %02X %02X %02X %02X\n",
           (unsigned long)(ms/1000), (unsigned long)(ms%1000),
           ps, sa, page_label(page),
           sa_type,
           data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7]);
}

// ===== Декодер standard =====
static void print_protect_alarm(uint8_t p0, uint8_t p1, uint8_t a2, uint8_t a3) {
    printf("  PROT[");
    if (p0 & 0x02) printf("OV ");
    if (p0 & 0x04) printf("UV ");
    if (p0 & 0x08) printf("OT ");
    if (p0 & 0x10) printf("UT ");
    if (p0 & 0x80) printf("DIS_OC ");
    if (p1 & 0x01) printf("CHG_OC ");
    if (p1 & 0x08) printf("SYS_ERR ");
    if ((p0 & 0xFE) == 0 && (p1 & 0x09) == 0) printf("none");
    printf("] ALM[");
    if (a2 & 0x02) printf("HV ");
    if (a2 & 0x04) printf("LV ");
    if (a2 & 0x08) printf("HT ");
    if (a2 & 0x10) printf("LT ");
    if (a2 & 0x80) printf("DIS_HC ");
    if (a3 & 0x01) printf("CHG_HC ");
    if (a3 & 0x08) printf("SLAVE_OFF ");
    if ((a2 & 0xFE) == 0 && (a3 & 0x09) == 0) printf("none");
    printf("]");
}

static void handle_std_frame(uint32_t id, const uint8_t *data, uint8_t dlc, uint32_t ms) {
    total_std++;

    uint8_t b0 = dlc > 0 ? data[0] : 0;
    uint8_t b1 = dlc > 1 ? data[1] : 0;
    uint8_t b2 = dlc > 2 ? data[2] : 0;
    uint8_t b3 = dlc > 3 ? data[3] : 0;
    uint8_t b4 = dlc > 4 ? data[4] : 0;
    uint8_t b5 = dlc > 5 ? data[5] : 0;
    uint8_t b6 = dlc > 6 ? data[6] : 0;
    uint8_t b7 = dlc > 7 ? data[7] : 0;

    switch (id) {
    case 0x351: {
        if (dlc < 8) return;
        uint16_t vchg = b0 | (b1 << 8);
        int16_t  ichg = (int16_t)(b2 | (b3 << 8));
        int16_t  idis = (int16_t)(b4 | (b5 << 8));
        uint16_t vdis = b6 | (b7 << 8);

        bool garbage =
            vchg < 400   || vchg > 800 ||
            vdis < 400   || vdis > 800 ||
            ichg < -3000 || ichg > 3000 ||
            idis < -3000 || idis > 3000 ||
            vchg == 0xFFFF || vdis == 0xFFFF ||
            vchg == 0x7FFF || vdis == 0x7FFF;

        if (garbage) {
            garbage_351++;
            printf("%6lu.%03lu STD 0x351 GARBAGE ignored: "
                   "raw=%02X %02X %02X %02X %02X %02X %02X %02X\n",
                   (unsigned long)(ms/1000), (unsigned long)(ms%1000),
                   b0, b1, b2, b3, b4, b5, b6, b7);
            return;
        }

        pylon.charge_voltage_limit_0_1v    = vchg;
        pylon.charge_current_limit_0_1a    = ichg;
        pylon.discharge_current_limit_0_1a = idis;
        pylon.discharge_voltage_limit_0_1v = vdis;
        pylon.limits_valid = true;
        pylon.cnt_351++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x351 LIMITS Vchg=%.1fV Ichg=%.1fA Idis=%.1fA Vdis=%.1fV\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               vchg / 10.0, ichg / 10.0, idis / 10.0, vdis / 10.0);
#endif
        return;
    }
    case 0x355: {
        if (dlc < 4) return;
        uint16_t soc = b0 | (b1 << 8);
        uint16_t soh = b2 | (b3 << 8);

        bool garbage =
            soc > 100 || soh > 100 ||
            soc == 0xFFFF || soh == 0xFFFF ||
            soc == 0x7FFF || soh == 0x7FFF;

        if (garbage) {
            garbage_355++;
            printf("%6lu.%03lu STD 0x355 GARBAGE ignored: "
                   "raw=%02X %02X %02X %02X %02X %02X %02X %02X\n",
                   (unsigned long)(ms/1000), (unsigned long)(ms%1000),
                   b0, b1, b2, b3, b4, b5, b6, b7);
            return;
        }

        pylon.soc_pct = soc;
        pylon.soh_pct = soh;
        pylon.soc_valid = true;
        pylon.cnt_355++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x355 SOC=%u%% SOH=%u%%\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000), soc, soh);
#endif
        return;
    }
    case 0x356: {
        if (dlc < 6) return;
        uint16_t vavg = b0 | (b1 << 8);
        int16_t  curr = (int16_t)(b2 | (b3 << 8));
        int16_t  temp = (int16_t)(b4 | (b5 << 8));

        bool garbage =
            vavg < 4000 || vavg > 8000 ||
            curr < -3000 || curr > 3000 ||
            temp < -400  || temp > 1250 ||
            vavg == 0xFFFF || vavg == 0x7FFF;

        if (garbage) {
            garbage_356++;
            printf("%6lu.%03lu STD 0x356 GARBAGE ignored: "
                   "raw=%02X %02X %02X %02X %02X %02X %02X %02X\n",
                   (unsigned long)(ms/1000), (unsigned long)(ms%1000),
                   b0, b1, b2, b3, b4, b5, b6, b7);
            return;
        }

        pylon.avg_module_voltage_0_01v = vavg;
        pylon.total_current_0_1a       = curr;
        pylon.avg_cell_temp_0_1c       = temp;
        pylon.analog_valid = true;
        pylon.cnt_356++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x356 Vavg=%.2fV I=%.1fA Tavg=%.1fC\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               vavg / 100.0, curr / 10.0, temp / 10.0);
#endif
        return;
    }
    case 0x359: {
        if (dlc < 7) return;
        pylon.protect0 = b0;
        pylon.protect1 = b1;
        pylon.alarm2   = b2;
        pylon.alarm3   = b3;
        pylon.module_count    = b4;
        pylon.manufacturer[0] = b5;
        pylon.manufacturer[1] = b6;
        pylon.manufacturer[2] = 0;
        pylon.alarm_valid = true;
        pylon.cnt_359++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x359 mod=%u mfg=%c%c\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               b4, b5, b6);
        print_protect_alarm(b0, b1, b2, b3);
        printf("\n");
#endif
        return;
    }
    case 0x35C: {
        if (dlc < 1) return;
        pylon.bms_request = b0;
        pylon.request_valid = true;
        pylon.cnt_35C++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x35C FC=%d FF=%d/%d DIS_EN=%d CHG_EN=%d\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               (b0 >> 3) & 1, (b0 >> 4) & 1, (b0 >> 5) & 1,
               (b0 >> 6) & 1, (b0 >> 7) & 1);
#endif
        return;
    }
    case 0x35E: {
        if (dlc < 5) return;
        char new_brand[6] = {0};
        memcpy(new_brand, data, 5);
        memcpy(pylon.brand, new_brand, 5);
        pylon.brand[5] = 0;
        pylon.brand_valid = true;
        pylon.cnt_35E++;
        bool changed = !pylon.last_brand_valid ||
                       (strcmp(pylon.last_brand, new_brand) != 0);
        if (changed) {
            memcpy(pylon.last_brand, new_brand, 6);
            pylon.last_brand_valid = true;
#if VERBOSE_STD_DECODED
            printf("%6lu.%03lu STD 0x35E BRAND=%.5s\n",
                   (unsigned long)(ms/1000), (unsigned long)(ms%1000), pylon.brand);
#endif
        }
        return;
    }
    case 0x350: {
        if (dlc < 2) return;
        pylon.custom0 = b0;
        pylon.custom1 = b1;
        pylon.custom_valid = true;
        pylon.cnt_350++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x350 MOSFAIL_CHG=%d MOSFAIL_DIS=%d SOC_IMB=%d FLOAT_CHG=%d\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               (b0 >> 6) & 1, (b0 >> 7) & 1, (b1 >> 6) & 1, (b1 >> 7) & 1);
#endif
        return;
    }
    case 0x35A: {
        pylon.cnt_35A++;
        if (dlc < 4) return;
        memcpy(pylon.ext_alarm, data, 4);
        pylon.ext_alarm_valid = true;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x35A EXT_ALM %02X %02X %02X %02X\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000), b0, b1, b2, b3);
#endif
        return;
    }
    case 0x372: {
        if (dlc < 8) return;
        pylon.modules_online            = b0 | (b1 << 8);
        pylon.modules_charge_blocked    = b2 | (b3 << 8);
        pylon.modules_discharge_blocked = b4 | (b5 << 8);
        pylon.modules_offline           = b6 | (b7 << 8);
        pylon.module_status_valid = true;
        pylon.cnt_372++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x372 MOD_STAT online=%u chg_blk=%u dis_blk=%u off=%u\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               pylon.modules_online, pylon.modules_charge_blocked,
               pylon.modules_discharge_blocked, pylon.modules_offline);
#endif
        return;
    }
    case 0x373: {
        if (dlc < 8) return;
        pylon.min_cell_voltage_mv = b0 | (b1 << 8);
        pylon.max_cell_voltage_mv = b2 | (b3 << 8);
        pylon.min_cell_temp_k     = b4 | (b5 << 8);
        pylon.max_cell_temp_k     = b6 | (b7 << 8);
        pylon.minmax_valid = true;
        pylon.cnt_373++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x373 Vmin=%umV Vmax=%umV Tmin=%.2fC Tmax=%.2fC\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               pylon.min_cell_voltage_mv, pylon.max_cell_voltage_mv,
               pylon.min_cell_temp_k - 273.15, pylon.max_cell_temp_k - 273.15);
#endif
        return;
    }
    case 0x374:
    case 0x375:
    case 0x376:
    case 0x377: {
        char *dst = NULL;
        switch (id) {
        case 0x374: dst = pylon.addr_min_v; break;
        case 0x375: dst = pylon.addr_max_v; break;
        case 0x376: dst = pylon.addr_min_t; break;
        case 0x377: dst = pylon.addr_max_t; break;
        }
        if (!dst || dlc < 1) return;
        int n = dlc < 8 ? dlc : 8;
        memcpy(dst, data, n);
        dst[n] = 0;
        pylon.addr_valid = true;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x%03lX ADDR=%.*s\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               (unsigned long)id, n, dst);
#endif
        return;
    }
    case 0x379: {
        if (dlc < 4) return;
        pylon.total_capacity_ah = b0 | (b1 << 8) |
                                  ((uint32_t)b2 << 16) | ((uint32_t)b3 << 24);
        pylon.capacity_valid = true;
        pylon.cnt_379++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x379 CAP=%luAh\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               (unsigned long)pylon.total_capacity_ah);
#endif
        return;
    }
    case 0x370: {
        if (dlc < 8) return;
        memcpy(pylon.model_name, data, 8);
        pylon.cnt_370++;
        return;
    }
    case 0x371: {
        if (dlc < 8) return;
        pylon.cnt_371++;
        if (pylon.cnt_370 > 0) {
            memcpy(pylon.model_name + 8, data, 8);
            pylon.model_name[16] = 0;
            pylon.model_valid = true;
            bool changed = !pylon.last_model_full_valid ||
                           (strcmp(pylon.last_model_full, pylon.model_name) != 0);
            if (changed) {
                memcpy(pylon.last_model_full, pylon.model_name, 17);
                pylon.last_model_full_valid = true;
#if VERBOSE_STD_DECODED
                printf("%6lu.%03lu STD 0x370/371 MODEL='%s'\n",
                       (unsigned long)(ms/1000), (unsigned long)(ms%1000),
                       pylon.model_name);
#endif
            }
        }
        return;
    }
    case 0x35F: {
        if (dlc < 8) return;
        uint16_t new_fw  = (uint16_t)(b2 | (b3 << 8));
        uint16_t new_cap = (uint16_t)(b4 | (b5 << 8));
        pylon.fw_version           = new_fw;
        pylon.capacity_ah_from_35f = new_cap;
        pylon.fw_valid = true;
        pylon.cnt_35F++;
        bool changed = !pylon.last_fw_35f_valid ||
                       (pylon.last_fw_35f  != new_fw) ||
                       (pylon.last_cap_35f != new_cap);
        if (changed) {
            pylon.last_fw_35f  = new_fw;
            pylon.last_cap_35f = new_cap;
            pylon.last_fw_35f_valid = true;
#if VERBOSE_STD_DECODED
            printf("%6lu.%03lu STD 0x35F raw=%02X %02X %02X %02X %02X %02X %02X %02X "
                   "fw=%u cap=%uAh\n",
                   (unsigned long)(ms/1000), (unsigned long)(ms%1000),
                   b0, b1, b2, b3, b4, b5, b6, b7,
                   new_fw, new_cap);
#endif
        }
        return;
    }
    case 0x70D: {
        if (dlc < 8) return;
        pylon.soc_vendor               = (uint16_t)(b0 | (b1 << 8));
        pylon.cell_count_vendor        = (uint16_t)(b2 | (b3 << 8));
        pylon.temp_sensor_count_vendor = (uint16_t)(b4 | (b5 << 8));
        pylon.capacity_ah_vendor       = (uint16_t)(b6 | (b7 << 8));
        pylon.vendor70d_valid = true;
        pylon.cnt_70D++;
#if VERBOSE_STD_DECODED
        printf("%6lu.%03lu STD 0x70D SOC=%u%% cells=%u temp_sensors=%u cap=%uAh\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               pylon.soc_vendor, pylon.cell_count_vendor,
               pylon.temp_sensor_count_vendor, pylon.capacity_ah_vendor);
#endif
        return;
    }
    case 0x30F: {
        pylon.cnt_30F++;
        bool changed = !pylon.last_30f_valid ||
                       (memcmp(pylon.last_30f, data, 8) != 0);
        if (changed) {
            memcpy(pylon.last_30f, data, 8);
            pylon.last_30f_valid = true;
#if VERBOSE_STD_DECODED
            printf("%6lu.%03lu STD 0x30F raw=%02X %02X %02X %02X %02X %02X %02X %02X\n",
                   (unsigned long)(ms/1000), (unsigned long)(ms%1000),
                   b0, b1, b2, b3, b4, b5, b6, b7);
#endif
        }
        return;
    }
    default:
        pylon.cnt_other++;
#if VERBOSE_STD_RAW
        printf("%6lu.%03lu STD 0x%03lX [%d] %02X %02X %02X %02X %02X %02X %02X %02X\n",
               (unsigned long)(ms/1000), (unsigned long)(ms%1000),
               (unsigned long)id, dlc, b0, b1, b2, b3, b4, b5, b6, b7);
#endif
        return;
    }
}

// ===== Чтение кадра из RXB (mutex) =====
static bool read_frame_into(uint8_t sidh_reg, can_frame_t *out) {
    xSemaphoreTakeRecursive(spi_mutex, portMAX_DELAY);

    memset(tx_buf, 0, 15);
    memset(rx_buf, 0, 15);
    tx_buf[0] = MCP_READ;
    tx_buf[1] = sidh_reg;

    spi_transaction_t t = {
        .length = 15 * 8,
        .tx_buffer = tx_buf,
        .rx_buffer = rx_buf
    };
    ESP_ERROR_CHECK(spi_device_transmit(spi, &t));

    uint8_t sidh     = rx_buf[2];
    uint8_t sidl     = rx_buf[3];
    uint8_t eid8     = rx_buf[4];
    uint8_t eid0     = rx_buf[5];
    uint8_t dlc_byte = rx_buf[6];
    uint8_t dlc      = dlc_byte & 0x0F;
    if (dlc > 8) dlc = 8;

    bool extended = (sidl & 0x08) != 0;
    bool rtr      = (dlc_byte & 0x40) != 0;

    if (rtr) {
        xSemaphoreGiveRecursive(spi_mutex);
        return false;
    }

    if (extended) {
        uint32_t sid = ((uint32_t)sidh << 3) | (sidl >> 5);
        uint32_t eid = ((uint32_t)(sidl & 0x07) << 15)
                     | ((uint32_t)eid8 << 7)
                     | (eid0 & 0x7F);
        out->id = (sid << 18) | eid;
    } else {
        out->id = ((uint32_t)sidh << 3) | (sidl >> 5);
    }
    out->extended = extended;
    out->dlc = dlc;
    out->ts_ms = (uint32_t)(esp_timer_get_time() / 1000);
    memcpy(out->data, &rx_buf[7], 8);

    xSemaphoreGiveRecursive(spi_mutex);
    return true;
}

// ===== Дамп Pylon =====
static void dump_pylon(void) {
    bool any = pylon.limits_valid || pylon.soc_valid || pylon.analog_valid ||
               pylon.alarm_valid || pylon.request_valid || pylon.brand_valid ||
               pylon.model_valid || pylon.fw_valid || pylon.vendor70d_valid ||
               pylon.custom_valid || pylon.module_status_valid ||
               pylon.minmax_valid || pylon.capacity_valid;
    if (!any) return;

    printf("\n----- Pylon LV CAN v2.0 standard frames -----\n");

    if (pylon.limits_valid) {
        printf("  0x351 limits: Vchg<=%.1fV Ichg<=%.1fA Idis<=%.1fA Vdis>=%.1fV\n",
               pylon.charge_voltage_limit_0_1v / 10.0,
               pylon.charge_current_limit_0_1a / 10.0,
               pylon.discharge_current_limit_0_1a / 10.0,
               pylon.discharge_voltage_limit_0_1v / 10.0);
    }
    if (pylon.soc_valid) {
        printf("  0x355 SOC=%u%% SOH=%u%%\n", pylon.soc_pct, pylon.soh_pct);
    }
    if (pylon.analog_valid) {
        printf("  0x356 Vavg=%.2fV I=%.1fA Tavg=%.1fC\n",
               pylon.avg_module_voltage_0_01v / 100.0,
               pylon.total_current_0_1a / 10.0,
               pylon.avg_cell_temp_0_1c / 10.0);
    }
    if (pylon.alarm_valid) {
        printf("  0x359 modules=%u mfg=%c%c",
               pylon.module_count, pylon.manufacturer[0], pylon.manufacturer[1]);
        print_protect_alarm(pylon.protect0, pylon.protect1,
                            pylon.alarm2, pylon.alarm3);
        printf("\n");
    }
    if (pylon.request_valid) {
        uint8_t r = pylon.bms_request;
        printf("  0x35C FC=%d FF=%d/%d DIS_EN=%d CHG_EN=%d\n",
               (r >> 3) & 1, (r >> 4) & 1, (r >> 5) & 1,
               (r >> 6) & 1, (r >> 7) & 1);
    }
    if (pylon.brand_valid)      printf("  0x35E brand=%s\n", pylon.brand);
    if (pylon.model_valid)      printf("  0x370/371 model='%s'\n", pylon.model_name);
    if (pylon.fw_valid)         printf("  0x35F fw=%u cap_from_35f=%uAh\n",
                                       pylon.fw_version, pylon.capacity_ah_from_35f);
    if (pylon.vendor70d_valid)  printf("  0x70D SOC=%u%% cells=%u temp_sensors=%u cap=%uAh\n",
                                       pylon.soc_vendor, pylon.cell_count_vendor,
                                       pylon.temp_sensor_count_vendor, pylon.capacity_ah_vendor);
    if (pylon.custom_valid)     printf("  0x350 MOSFAIL_CHG=%d MOSFAIL_DIS=%d SOC_IMB=%d FLOAT_CHG=%d\n",
                                       (pylon.custom0 >> 6) & 1, (pylon.custom0 >> 7) & 1,
                                       (pylon.custom1 >> 6) & 1, (pylon.custom1 >> 7) & 1);
    if (pylon.module_status_valid)
        printf("  0x372 online=%u chg_blk=%u dis_blk=%u offline=%u\n",
               pylon.modules_online, pylon.modules_charge_blocked,
               pylon.modules_discharge_blocked, pylon.modules_offline);
    if (pylon.minmax_valid)
        printf("  0x373 Vmin=%umV Vmax=%umV Tmin=%.2fC Tmax=%.2fC\n",
               pylon.min_cell_voltage_mv, pylon.max_cell_voltage_mv,
               pylon.min_cell_temp_k - 273.15, pylon.max_cell_temp_k - 273.15);
    if (pylon.capacity_valid)
        printf("  0x379 total_capacity=%luAh\n", (unsigned long)pylon.total_capacity_ah);

    printf("  std counts: 351=%lu 355=%lu 356=%lu 359=%lu 35C=%lu 35E=%lu "
           "350=%lu 35A=%lu 372=%lu 373=%lu 379=%lu "
           "370=%lu 371=%lu 35F=%lu 70D=%lu 30F=%lu other=%lu\n",
           (unsigned long)pylon.cnt_351, (unsigned long)pylon.cnt_355,
           (unsigned long)pylon.cnt_356, (unsigned long)pylon.cnt_359,
           (unsigned long)pylon.cnt_35C, (unsigned long)pylon.cnt_35E,
           (unsigned long)pylon.cnt_350, (unsigned long)pylon.cnt_35A,
           (unsigned long)pylon.cnt_372, (unsigned long)pylon.cnt_373,
           (unsigned long)pylon.cnt_379,
           (unsigned long)pylon.cnt_370, (unsigned long)pylon.cnt_371,
           (unsigned long)pylon.cnt_35F, (unsigned long)pylon.cnt_70D,
           (unsigned long)pylon.cnt_30F, (unsigned long)pylon.cnt_other);
    printf("---------------------------------------------\n");
}

static void dump_chan(void) {
    uint32_t now_ms = (uint32_t)(esp_timer_get_time() / 1000);

    printf("\n===== STATE DUMP  ext=%lu  std=%lu  drops=%lu =====\n",
           (unsigned long)total_ext, (unsigned long)total_std,
           (unsigned long)frame_queue_drops);

    for (int s = 0; s < MAX_PS_SLOTS; s++) {
        for (int pg = 0; pg < 2; pg++) {
            channel_state_t *c = &chan[s][pg];
            int covered = 0, stale_count = 0;
            for (int i = 0; i < MAX_CELLS; i++) {
                if (c->cell_valid[i]) {
                    covered++;
                    if ((uint32_t)(now_ms - c->cell_last_ms[i]) > STALE_MS)
                        stale_count++;
                }
            }
            if (covered == 0 && !c->pack_valid) continue;

            recompute_cells(c, now_ms);

            printf("PS=%02X %s  cells=%2d/%d  frames=%4lu",
                   0x08 + s, page_label(pg),
                   covered, MAX_CELLS, (unsigned long)c->frames);
            if (c->pack_valid)      printf("  pack=%.2fV", c->pack_mv / 100.0);
            if (c->cell_min_valid)  printf("  cmin=%4umV(sum)", c->cell_min_mv);
            if (c->cell_calc_valid)
                printf("  calc_min=%4umV calc_max=%4umV spread=%umV",
                       c->cell_calc_min_mv, c->cell_calc_max_mv,
                       c->cell_calc_max_mv - c->cell_calc_min_mv);
            if (stale_count > 0)
                printf("  [%d stale]", stale_count);
            printf("\n");

            if (stale_count > 0 && c->cell_fresh_valid) {
                printf("    fresh_min=%4umV fresh_max=%4umV fresh_spread=%umV\n",
                       c->cell_fresh_min_mv, c->cell_fresh_max_mv,
                       c->cell_fresh_max_mv - c->cell_fresh_min_mv);
            }

            for (int i = 0; i < MAX_CELLS; i++) {
                if (c->cell_valid[i]) {
                    uint32_t age = (uint32_t)(now_ms - c->cell_last_ms[i]);
                    if (age > STALE_MS) {
                        printf("    cell[%2d] = %4u mV  [STALE %lums]\n",
                               i, c->cells[i], (unsigned long)age);
                    } else {
                        printf("    cell[%2d] = %4u mV\n", i, c->cells[i]);
                    }
                }
            }
        }
    }

    printf("  Unknown SA types:");
    for (int i = 0; i < 128; i++) {
        if (unknown_sa_count[i]) {
            printf(" 0x%02X(%lu)", i, (unsigned long)unknown_sa_count[i]);
        }
    }
    printf("\n");
    printf("  Bus errors: rx0_ovr=%lu rx1_ovr=%lu errif=%lu merrf=%lu\n",
           (unsigned long)overflow_rx0, (unsigned long)overflow_rx1,
           (unsigned long)errif_count,  (unsigned long)merrf_count);
    printf("  Garbage ignored: A1=%lu 351=%lu 355=%lu 356=%lu\n",
           (unsigned long)garbage_a1,  (unsigned long)garbage_351,
           (unsigned long)garbage_355, (unsigned long)garbage_356);
    printf("=========================================\n");

    dump_pylon();
    printf("\n");
}

// ===== Задача 1: CAN RX =====
void task_can_rx(void *pvParameters) {
    printf("\n");
    printf("# ============================================================\n");
    printf("# CAN logger v9+: ext + Pylon v2.0 + Dyness vendor std (TX off)\n");
    printf("#   CAN RX task prio=%d, PRINT prio=%d, queue=%d\n",
           CAN_RX_TASK_PRIO, CAN_PRINT_TASK_PRIO, FRAME_QUEUE_SIZE);
    printf("#   RXB released before print; RXB read in loop\n");
    printf("#   stale cells >%dms flagged; fresh_min/max shown\n", STALE_MS);
    printf("#   sanity-check: 0x351/0x355/0x356 + A1 (drop 0xFFFF/0x7FFF garbage)\n");
    printf("#   TX (0x305+0x307) disabled: BMS fw=904 does not support extended [2.4]\n");
    printf("#   SPI mutex: recursive, RX+PRINT share bus\n");
    printf("#   filter: PS=00 SA=83/84 (master heartbeat/status)\n");
    printf("#   page-bit label: %s (see MULTI_MODULE_PAGE_AS_SLOT)\n",
           MULTI_MODULE_PAGE_AS_SLOT ? "slot1/slot2" : "HI/LO");
    printf("#   dump every %d ms\n", DUMP_PERIOD_MS);
    printf("# ============================================================\n\n");

    spi_bus_config_t buscfg = {
        .miso_io_num = PIN_NUM_MISO,
        .mosi_io_num = PIN_NUM_MOSI,
        .sclk_io_num = PIN_NUM_CLK,
        .quadwp_io_num = -1,
        .quadhd_io_num = -1,
        .max_transfer_sz = 32
    };
    spi_device_interface_config_t devcfg = {
        .clock_speed_hz = 2 * 1000 * 1000,
        .mode = 0,
        .spics_io_num = PIN_NUM_CS,
        .queue_size = 7,
    };
    ESP_ERROR_CHECK(spi_bus_initialize(SPI2_HOST, &buscfg, SPI_DMA_CH_AUTO));
    ESP_ERROR_CHECK(spi_bus_add_device(SPI2_HOST, &devcfg, &spi));

    mcp_reset();
    mcp_write(MCP_CANCTRL, 0x80);
    mcp_write(MCP_CNF1, 0x00);
    mcp_write(MCP_CNF2, 0x90);
    mcp_write(MCP_CNF3, 0x02);

    mcp_write(0x20, 0x00);
    mcp_write(0x21, 0x00);
    mcp_write(0x22, 0x00);
    mcp_write(0x23, 0x00);
    mcp_write(0x24, 0x00);
    mcp_write(0x25, 0x00);
    mcp_write(0x26, 0x00);
    mcp_write(0x27, 0x00);

    mcp_write(MCP_RXB0CTRL, 0x64);
    mcp_write(MCP_RXB1CTRL, 0x60);

    mcp_modify(MCP_CANCTRL, 0xE0, 0x00);

    int consecutive_ff = 0;

    while (1) {
        uint8_t intf = mcp_read(MCP_CANINTF);
        bool got_frame = false;

        if (intf == 0xFF) {
            if (++consecutive_ff > 20) {
                ESP_LOGE(TAG, "MCP2515 not responding (CANINTF=0xFF x%d). Reset.",
                         consecutive_ff);
                mcp_reset();
                mcp_write(MCP_CANCTRL, 0x80);
                mcp_write(MCP_CNF1, 0x00);
                mcp_write(MCP_CNF2, 0x90);
                mcp_write(MCP_CNF3, 0x02);
                mcp_write(0x20, 0x00); mcp_write(0x21, 0x00);
                mcp_write(0x22, 0x00); mcp_write(0x23, 0x00);
                mcp_write(0x24, 0x00); mcp_write(0x25, 0x00);
                mcp_write(0x26, 0x00); mcp_write(0x27, 0x00);
                mcp_write(MCP_RXB0CTRL, 0x64);
                mcp_write(MCP_RXB1CTRL, 0x60);
                mcp_modify(MCP_CANCTRL, 0xE0, 0x00);
                consecutive_ff = 0;
            }
            vTaskDelay(pdMS_TO_TICKS(10));
            continue;
        }
        consecutive_ff = 0;

        if (intf & 0x03) {
            uint8_t eflg = mcp_read(MCP_EFLG);
            if (eflg & 0x40) overflow_rx0++;
            if (eflg & 0x80) overflow_rx1++;
        }

        if (intf & 0x01) {
            can_frame_t f;
            if (read_frame_into(MCP_RXB0SIDH, &f)) {
                if (xQueueSend(frame_queue, &f, 0) != pdTRUE) {
                    frame_queue_drops++;
                }
            }
            mcp_modify(MCP_CANINTF, 0x01, 0x00);
            got_frame = true;
        }
        if (intf & 0x02) {
            can_frame_t f;
            if (read_frame_into(MCP_RXB1SIDH, &f)) {
                if (xQueueSend(frame_queue, &f, 0) != pdTRUE) {
                    frame_queue_drops++;
                }
            }
            mcp_modify(MCP_CANINTF, 0x02, 0x00);
            got_frame = true;
        }

        if (intf & 0x20) { errif_count++; mcp_modify(MCP_CANINTF, 0x20, 0x00); }
        if (intf & 0x80) { merrf_count++; mcp_modify(MCP_CANINTF, 0x80, 0x00); }

        if (!got_frame) vTaskDelay(1);
    }
}

// ===== Задача 2: PRINT =====
void task_print(void *pvParameters) {
    uint32_t last_dump_ms = 0;

    while (1) {
        can_frame_t f;
        bool got_any = false;

        while (xQueueReceive(frame_queue, &f, 0) == pdTRUE) {
            if (f.extended) handle_ext_frame(f.id, f.data, f.dlc, f.ts_ms);
            else            handle_std_frame(f.id, f.data, f.dlc, f.ts_ms);
            got_any = true;
        }

        uint32_t now_ms = (uint32_t)(esp_timer_get_time() / 1000);
        if ((uint32_t)(now_ms - last_dump_ms) >= DUMP_PERIOD_MS) {
            last_dump_ms = now_ms;
            dump_chan();
        }

        if (!got_any) vTaskDelay(1);
    }
}

void app_main(void) {

    spi_mutex = xSemaphoreCreateRecursiveMutex();
    if (spi_mutex == NULL) {
        ESP_LOGE(TAG, "Failed to create spi_mutex");
        return;
    }

    frame_queue = xQueueCreate(FRAME_QUEUE_SIZE, sizeof(can_frame_t));
    if (frame_queue == NULL) {
        ESP_LOGE(TAG, "Failed to create frame queue");
        return;
    }

    xTaskCreatePinnedToCore(task_can_rx, "CAN_RX",    4096, NULL,
                            CAN_RX_TASK_PRIO,    NULL, 1);
    xTaskCreatePinnedToCore(task_print,  "CAN_PRINT", 8192, NULL,
                            CAN_PRINT_TASK_PRIO, NULL, 0);

}
