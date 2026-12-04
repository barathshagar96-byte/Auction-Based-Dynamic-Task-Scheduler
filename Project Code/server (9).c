/*
 * Auction-Based Dynamic Task Scheduler - QNX side
 *
 *  1. Main thread     : receives sensor lines from the ESP8266 over TCP
 *  2. Worker threads  : one per monitoring task (GAS, VIBRATION,
 *                       TEMP, PROXIMITY, OVERRIDE)
 *  3. Auctioneer      : every AUCTION_MS it turns each reading into a bid,
 *                       ranks the bids and changes the QNX thread priorities
 *  4. Dashboard       : a small web server (port 8080) shows everything live in a
 *                       browser: bids, winner, priorities, sensors, latency
 *                       (needs dashboard_html.h in the same folder)
 *  5. Latency test    : started from the dashboard (button). It compares STATIC
 *                       fixed priorities with the AUCTION. Nothing about it is
 *                       printed in this console - the results are on the dashboard.
 *
 *  The QNX console only shows the auction table and the winner messages.
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <pthread.h>
#include <time.h>
#include <stdint.h>
#include <semaphore.h>
#include <signal.h>
#include <sys/time.h>

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#include "dashboard_html.h"      /* the dashboard web page (keep it next to server.c) */

#define PORT        5000
#define BUFFER_SIZE 1024

/* ---------------- Tuning constants (change these to tune the system) ------ */
#define AUCTION_MS     100     /* how often the auction runs                  */
#define STATUS_SEC     2       /* how often the table is printed              */
#define PRIO_MANAGER   50      /* receiver + auctioneer (must beat the workers)*/
#define PRIO_BASE      10      /* priority of a task nobody is worried about  */
#define PRIO_STEP      5       /* extra priority per rank above the last      */
#define PRIO_OVERRIDE  40      /* emergency override task                     */
#define IDLE_BID       10.0f   /* bids below this mean "nothing urgent"       */
#define OVR_BID        1000.0f /* override button always wins                 */
#define WARMUP_READINGS 10     /* readings skipped at start while data settles */

/* ---------------- Live dashboard (open http://<QNX IP>:8080 in a browser) ---- */
#define ENABLE_DASHBOARD 1     /* 1 = start the dashboard web server, 0 = off          */
#define HTTP_PORT        8080
#define PRIO_HTTP        45    /* above the task threads so the page never freezes     */

/* ---------------- Latency test (STATIC priorities vs AUCTION) ----------------- */
#define ENABLE_LATENCY_TEST 1  /* 1 = the dashboard can run the latency test, 0 = off    */
#define BENCH_REPEATS      2   /* bursts for each "most urgent" task in one round        */
#define BENCH_GAP_MS       150 /* quiet time before each burst                           */
#define BENCH_TIMEOUT_MS   2000/* give up on a burst after this long                     */
#define HANDLER_MS         10  /* CPU work a task needs to handle one event              */

/* ===================================================================
 *  GAS (MQ135)  -  set the three levels below for your sensor
 *
 *    NORMAL    : the reading in clean air                 -> bid 0
 *    THRESHOLD : above this value the task is in ALARM
 *    MAX       : the reading that gives the full bid of 100
 *
 *  Zones:
 *    reading up to NORMAL        -> bid 0
 *    NORMAL ... THRESHOLD        -> bid rises slowly from 0 to 9 (not urgent yet)
 *    above THRESHOLD             -> bid jumps to ALARM_BID_MIN (30) and rises
 *                                   to 100 at MAX. It wins the auction unless
 *                                   another task is even more urgent.
 *
 *  Look at the "SENSOR READING" column in clean air for a minute, then
 *  set NORMAL to that value and THRESHOLD a little above the highest
 *  clean-air value you saw.
 * =================================================================== */
/* The ESP8266 sends the MQ135 reading in MILLIVOLTS (0 - 3000 mV) measured
 * at the ESP8266 analog pin A0. These starting values are guesses - read your
 * own clean-air numbers from the table and change them. */
#define MQ135_NORMAL     740.0f    /* MQ135 reading in clean air (mV)            */
#define MQ135_THRESHOLD  900.0f    /* MQ135 alarm level (mV)                     */
#define MQ135_MAX        1600.0f   /* MQ135 reading that means full danger (mV)  */

#define ALARM_BID_MIN    30.0f     /* bid given the moment THRESHOLD is passed   */

/* Vibration: SHAKING (g) or TURNING (degrees per second) - the larger counts */
#define VIB_START      0.15f   /* below this = normal noise (bid 0)            */
#define VIB_FULL       1.00f   /* this much shaking = full danger              */
#define ROT_START      20.0f   /* below this turning speed = bid 0             */
#define ROT_FULL       200.0f  /* this turning speed = full danger             */

#define TEMP_START     34.0f   /* deg C where urgency starts                   */
#define TEMP_FULL      55.0f   /* deg C = full danger                          */

/* Proximity: only an object CLOSER than DIST_FAR counts */
#define DIST_FAR       30.0f   /* cm: farther than this = ignored              */
#define DIST_NEAR      8.0f    /* cm: closer than this = full danger           */
#define PROX_CONFIRM   2       /* must be seen in this many readings in a row  */

/* ---------------- Tasks ---------------------------------------------------- */
enum { T_GAS, T_VIB, T_TEMP, T_PROX, T_OVR, T_COUNT };

static const char  *task_name[T_COUNT]   =
    { "GAS", "VIBRATION", "TEMP", "PROXIMITY", "OVERRIDE" };
static const float  task_weight[T_COUNT] = { 1.0f, 0.8f, 0.8f, 0.7f, 1.0f };

/* Fixed priorities for the STATIC baseline - chosen once at design time and never
 * changed:  GAS     VIB     TEMP    PROX    OVR                                     */
static const int    static_prio[T_COUNT] = { 30, 25, 20, 15, 40 };

typedef struct
{
    int   gas;    /* MQ135 in millivolts (0-3000)        */
    float vib;    /* shaking in g, -1 = sensor failed    */
    float rot;    /* turning in deg/s, -1 = sensor failed*/
    float temp;   /* deg C                               */
    float dist;   /* cm, -1 = no object                  */
    int   btn;    /* 1 = emergency override pressed      */
} SensorData;

/* ---------------- Shared data ---------------------------------------------- */
static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
static SensorData      g_data;
static int             g_ready = 0;        /* 1 once the first readings settled  */
static int             g_link  = 0;        /* 1 while the ESP8266 is connected     */

static pthread_t       g_worker[T_COUNT];
static volatile unsigned long g_work[T_COUNT];   /* work cycles done by each task */
static int             g_warned = 0;

/* Used by the latency test */
enum { MODE_STATIC = 0, MODE_AUCTION = 1 };
#define BENCH_TASKS 4                        /* GAS, VIB, TEMP, PROX take part       */
static volatile int     g_bench = 0;         /* 1 while the latency test is running  */
static sem_t            g_sem[BENCH_TASKS];  /* releases a task when its event comes */
static volatile int64_t g_start_ns[BENCH_TASKS];   /* when the task started (ns)     */
static volatile int     g_done[BENCH_TASKS];       /* 1 when the task finished       */

/* What the dashboard shows: filled in by the auctioneer and the latency check */
typedef struct
{
    float         bid[T_COUNT];
    int           prio[T_COUNT];
    unsigned long work[T_COUNT];        /* work cycles per second              */
    int           winner;               /* -1 = nobody is urgent               */
    int           lat_state;            /* 1 while the latency test runs       */
    int           lat_round;            /* rounds finished in this test        */
    int           lat_rounds;           /* rounds asked for                    */
    int           lat_checks;           /* rounds finished since the reset     */
    int           lat_timeouts;         /* events that never started           */
    double        lat_static[BENCH_TASKS];   /* average wait in ms, static     */
    double        lat_auction[BENCH_TASKS];  /* average wait in ms, auction    */
    double        lat_static_worst[BENCH_TASKS];
    double        lat_auction_worst[BENCH_TASKS];
} Snapshot;

static pthread_mutex_t g_snap_lock = PTHREAD_MUTEX_INITIALIZER;
static Snapshot        g_snap;
static int64_t         g_boot_ns = 0;       /* when the program started        */

/* Controls that come from the dashboard buttons */
static volatile int    g_live_mode = MODE_AUCTION;  /* AUCTION or STATIC (live)   */
static volatile int    g_lat_request = 0;           /* rounds the user asked for  */
static volatile int    g_lat_reset = 0;             /* 1 = clear the results      */
static volatile int    g_lat_busy = 0;              /* 1 while a test is queued/running */
static int             g_cores = 1;                 /* CPU cores seen by QNX      */

/* ---------------- Helpers -------------------------------------------------- */
static void set_prio(pthread_t th, int prio)
{
    int rc = pthread_setschedprio(th, prio);
    if (rc != 0 && !g_warned)
    {
        fprintf(stderr, "pthread_setschedprio failed: %s\n", strerror(rc));
        g_warned = 1;
    }
}

static int64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

static void sleep_ms(long ms)
{
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static float clamp100(float x)
{
    if (x < 0.0f)   return 0.0f;
    if (x > 100.0f) return 100.0f;
    return x;
}

/* Maps v to 0..100: v == lo gives 0, v == hi gives 100 (hi may be < lo) */
static float scale(float v, float lo, float hi)
{
    return clamp100((v - lo) / (hi - lo) * 100.0f);
}

/* Gas bid: calm zone, warning zone, alarm zone */
static float gas_bid(float reading, float normal, float threshold, float max_level)
{
    if (reading <= normal)
        return 0.0f;

    if (reading <= threshold)
        return (reading - normal) / (threshold - normal) * 9.0f;

    return ALARM_BID_MIN +
           (100.0f - ALARM_BID_MIN) * clamp100((reading - threshold) / (max_level - threshold) * 100.0f) / 100.0f;
}

static float max2(float a, float b)
{
    return (a > b) ? a : b;
}

static int parse_line(const char *line, SensorData *d)
{
    int n = sscanf(line, "GAS=%d,VIB=%f,ROT=%f,TEMP=%f,DIST=%f,BTN=%d",
                   &d->gas, &d->vib, &d->rot, &d->temp, &d->dist, &d->btn);
    return (n == 6);
}

/* ---------------- THE BID FORMULA ------------------------------------------
 * Every task turns its live reading into an urgency score 0..100, then
 * multiplies it by a safety weight. The override button bids OVR_BID.
 */
static void compute_bids(const SensorData *d, float bid[T_COUNT])
{
    bid[T_GAS] = task_weight[T_GAS] *
        gas_bid((float)d->gas, MQ135_NORMAL, MQ135_THRESHOLD, MQ135_MAX);

    {
        float shake = (d->vib < 0.0f) ? 0.0f : scale(d->vib, VIB_START, VIB_FULL);
        float turn  = (d->rot < 0.0f) ? 0.0f : scale(d->rot, ROT_START, ROT_FULL);
        bid[T_VIB] = task_weight[T_VIB] * max2(shake, turn);
    }

    bid[T_TEMP] = task_weight[T_TEMP] * scale(d->temp, TEMP_START, TEMP_FULL);

    bid[T_PROX] = (d->dist < 0.0f) ? 0.0f
                : task_weight[T_PROX] * scale(d->dist, DIST_FAR, DIST_NEAR);

    bid[T_OVR]  = d->btn ? OVR_BID : 0.0f;
}

/* ---------------- Worker threads -------------------------------------------
 * Each worker pretends to handle its sensor: 5 ms of CPU work, 5 ms rest.
 * Counting the cycles shows which task QNX is giving the CPU to.
 */
static void busy_ms(long ms)
{
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    do
    {
        clock_gettime(CLOCK_MONOTONIC, &t1);
    } while ((t1.tv_sec - t0.tv_sec) * 1000L +
             (t1.tv_nsec - t0.tv_nsec) / 1000000L < ms);
}

static void *worker_main(void *arg)
{
    int id = (int)(long)arg;
    struct timespec rest = { 0, 5 * 1000000L };
    struct timespec idle = { 0, 10 * 1000000L };

    set_prio(pthread_self(), PRIO_BASE);

    while (1)
    {
        if (!g_bench)
        {
            /* LIVE MODE: constant pretend-work so the CPU WORK/s column means something */
            busy_ms(5);
            g_work[id]++;
            nanosleep(&rest, NULL);
        }
        else if (id < BENCH_TASKS)
        {
            /* LATENCY TEST: sleep until our event arrives, then handle it */
            sem_wait(&g_sem[id]);
            if (!g_bench) continue;          /* woken only to go back to live mode */
            g_start_ns[id] = now_ns();       /* the moment this task got the CPU   */
            busy_ms(HANDLER_MS);             /* handle the event                   */
            __sync_synchronize();
            g_done[id] = 1;
        }
        else
        {
            nanosleep(&idle, NULL);          /* the override task does nothing in the test */
        }
    }
    return NULL;
}

/* ---------------- Printing the status table --------------------------------- */
static void print_legend(void)
{
    printf("\nHOW TO READ THE TABLE\n");
    printf("  SENSOR READING : what the sensor is measuring right now\n");
    printf("  BID            : how urgent that task is (0 = calm, 100 = emergency)\n");
    printf("  PRIORITY       : QNX priority given to the task (10 = normal, higher runs first)\n");
    printf("  CPU WORK/s     : how much work the task got done per second\n");
    printf("                   (a task with higher priority gets more of the CPU)\n\n");
}

static void print_table(const SensorData *d,
                        const float bid[T_COUNT], const int prio[T_COUNT],
                        const unsigned long work[T_COUNT], int winner, int mode)
{
    char reading[T_COUNT][48];
    int i;

    printf(" SCHEDULER MODE: %s\n", mode == MODE_STATIC
           ? "STATIC (priorities are fixed, the bids do not change them)"
           : "AUCTION (priorities follow the bids)");

    snprintf(reading[T_GAS], sizeof(reading[0]), "MQ135 = %d (alarm > %.0f)", d->gas, MQ135_THRESHOLD);
    snprintf(reading[T_VIB], sizeof(reading[0]), "shake %.2f g, turn %.0f deg/s",
             d->vib < 0 ? 0.0f : d->vib, d->rot < 0 ? 0.0f : d->rot);
    snprintf(reading[T_TEMP], sizeof(reading[0]), "%.1f C", d->temp);
    if (d->dist < 0.0f)
        snprintf(reading[T_PROX], sizeof(reading[0]), "no object nearby");
    else
        snprintf(reading[T_PROX], sizeof(reading[0]), "object at %.1f cm", d->dist);
    snprintf(reading[T_OVR], sizeof(reading[0]), "%s", d->btn ? "PRESSED" : "not pressed");

    printf("--------------------------------------------------------------------------------\n");
    printf(" %-10s %-32s %7s  %8s  %10s\n", "TASK", "SENSOR READING", "BID", "PRIORITY", "CPU WORK/s");
    printf("--------------------------------------------------------------------------------\n");
    for (i = 0; i < T_COUNT; i++)
    {
        printf(" %-10s %-32s %7.1f  %8d  %10lu %s\n",
               task_name[i], reading[i], bid[i], prio[i], work[i],
               (i == winner) ? (mode == MODE_STATIC ? "<== TOP BID" : "<== WINNER") : "");
    }
    printf("--------------------------------------------------------------------------------\n\n");
}

/* ---------------- Auction helpers ------------------------------------------- */
/* Ranks the bids (rank 0 = highest) and works out the priority each task gets.
 * Returns the winning task, or -1 if nothing is urgent. */
static int rank_priorities(const float bid[T_COUNT], int new_prio[T_COUNT])
{
    int i, j;
    int winner = -1;

    for (i = 0; i < T_COUNT; i++)
    {
        int rank = 0;
        for (j = 0; j < T_COUNT; j++)
        {
            if (bid[j] > bid[i]) rank++;
        }

        if (bid[i] < IDLE_BID)
            new_prio[i] = PRIO_BASE;
        else
            new_prio[i] = PRIO_BASE + PRIO_STEP * (T_COUNT - 1 - rank);

        if (rank == 0 && bid[i] >= IDLE_BID) winner = i;
    }
    if (bid[T_OVR] >= OVR_BID) new_prio[T_OVR] = PRIO_OVERRIDE;

    return winner;
}

static void apply_priorities(const int prio[T_COUNT])
{
    int i;
    for (i = 0; i < T_COUNT; i++) set_prio(g_worker[i], prio[i]);
}

/* ---------------- Auctioneer ----------------------------------------------- */
static void *auctioneer_main(void *arg)
{
    int cur_prio[T_COUNT];
    unsigned long last_work[T_COUNT];
    int last_winner = -2;
    int tick = 0;
    int resync = 1;
    int i;
    unsigned long snap_last[T_COUNT];
    unsigned long snap_rate[T_COUNT];
    int snap_tick = 0;
    int last_mode = MODE_AUCTION;

    (void)arg;
    set_prio(pthread_self(), PRIO_MANAGER);

    for (i = 0; i < T_COUNT; i++)
    {
        cur_prio[i] = PRIO_BASE;
        last_work[i] = 0;
        snap_last[i] = 0;
        snap_rate[i] = 0;
    }
    g_snap.winner = -1;

    while (1)
    {
        SensorData d;
        int ready;
        float bid[T_COUNT];
        int new_prio[T_COUNT];
        int winner;
        int live_mode = g_live_mode;
        struct timespec ts = { 0, AUCTION_MS * 1000000L };

        if (g_bench)                 /* the latency test controls the priorities */
        {
            resync = 1;
            nanosleep(&ts, NULL);
            continue;
        }
        if (resync)                  /* start the live display fresh */
        {
            for (i = 0; i < T_COUNT; i++) last_work[i] = g_work[i];
            tick = 0;
            resync = 0;
        }

        pthread_mutex_lock(&g_lock);
        d = g_data;
        ready = g_ready && g_link;
        pthread_mutex_unlock(&g_lock);

        if (ready)
        {
            compute_bids(&d, bid);
        }
        else
        {
            for (i = 0; i < T_COUNT; i++) bid[i] = 0.0f;
        }

        winner = rank_priorities(bid, new_prio);
        if (live_mode == MODE_STATIC)          /* STATIC: priorities never follow the bids */
        {
            for (i = 0; i < T_COUNT; i++) new_prio[i] = static_prio[i];
        }
        apply_priorities(new_prio);
        for (i = 0; i < T_COUNT; i++) cur_prio[i] = new_prio[i];

        if (live_mode != last_mode)
        {
            printf(">>> SCHEDULER MODE: %s\n", live_mode == MODE_STATIC
                   ? "STATIC (priorities are now fixed)" : "AUCTION (priorities follow the bids)");
            last_mode = live_mode;
        }

        /* Publish the numbers for the dashboard (work per second is updated once a second) */
        if (++snap_tick >= 1000 / AUCTION_MS)
        {
            snap_tick = 0;
            for (i = 0; i < T_COUNT; i++)
            {
                unsigned long w = g_work[i];
                snap_rate[i] = w - snap_last[i];
                snap_last[i] = w;
            }
        }
        pthread_mutex_lock(&g_snap_lock);
        for (i = 0; i < T_COUNT; i++)
        {
            g_snap.bid[i] = bid[i];
            g_snap.prio[i] = cur_prio[i];
            g_snap.work[i] = snap_rate[i];
        }
        g_snap.winner = ready ? winner : -1;
        pthread_mutex_unlock(&g_snap_lock);

        if (ready && winner != last_winner)
        {
            /* no message for the very first "all normal" state */
            if (!(last_winner == -2 && winner == -1))
            {
                printf(">>> WINNER CHANGED: %s -> %s\n",
                       last_winner < 0 ? "none" : task_name[last_winner],
                       winner < 0 ? "none (all normal)" : task_name[winner]);
            }
            last_winner = winner;
        }

        /* Status table every STATUS_SEC seconds */
        if (++tick >= (STATUS_SEC * 1000) / AUCTION_MS)
        {
            tick = 0;
            if (!ready)
            {
                printf("(waiting for live sensor data)\n");
                for (i = 0; i < T_COUNT; i++) last_work[i] = g_work[i];
            }
            else
            {
                unsigned long rate[T_COUNT];
                for (i = 0; i < T_COUNT; i++)
                {
                    unsigned long w = g_work[i];
                    rate[i] = (w - last_work[i]) / STATUS_SEC;
                    last_work[i] = w;
                }
                print_table(&d, bid, cur_prio, rate, winner, live_mode);
            }
        }

        nanosleep(&ts, NULL);
    }
    return NULL;
}

/* ---------------- Handle one parsed line from the ESP8266 --------------------- */
static void on_reading(const SensorData *in)
{
    static int    warmup_n = 0;
    static int    prox_hits = 0;
    SensorData d = *in;

    /* Proximity: only believe an object that is close AND seen several times in a row */
    if (d.dist >= 2.0f && d.dist <= DIST_FAR)
        prox_hits++;
    else
        prox_hits = 0;
    if (prox_hits < PROX_CONFIRM)
        d.dist = -1.0f;

    pthread_mutex_lock(&g_lock);

    g_link = 1;

    g_data = d;

    /* Skip the first few readings while the stream settles */
    if (!g_ready)
    {
        warmup_n++;
        if (warmup_n >= WARMUP_READINGS)
        {
            g_ready = 1;
            printf("Sensor data is live.\n");
            printf("MQ135: normal %.0f, alarm above %.0f\n", MQ135_NORMAL, MQ135_THRESHOLD);
            print_legend();
        }
    }

    pthread_mutex_unlock(&g_lock);
}

/* ---------------- Latency check: STATIC priorities vs AUCTION ---------------
 * Four events arrive at the same moment (one for each sensor task). One of
 * them is the MOST URGENT (highest bid); the others have lower bids.
 * We measure how long the most urgent task waits before it starts running.
 *
 *   STATIC  : priorities never change (GAS highest ... PROXIMITY lowest)
 *   AUCTION : the bids are ranked first, so the most urgent task gets the
 *             highest priority, whichever task it is
 *
 * One round makes every task the most urgent task BENCH_REPEATS times (in both
 * modes). The dashboard asks for N rounds; the results are averaged over all
 * rounds since the last reset and shown on the dashboard only.
 */
static double g_res[2][BENCH_TASKS][BENCH_REPEATS];   /* latency in ms, this round */
static double g_run_sum[2][BENCH_TASKS];              /* total over all rounds     */
static double g_run_worst[2][BENCH_TASKS];            /* longest wait seen (ms)    */
static int    g_run_n = 0;                            /* samples per task so far   */
static int    g_run_timeouts = 0;
static int    g_timeouts[2];

static void run_phase(int mode)
{
    int k, rep, i;

    if (mode == MODE_STATIC)
        apply_priorities(static_prio);

    sleep_ms(100);

    for (k = 0; k < BENCH_TASKS; k++)
    {
        for (rep = 0; rep < BENCH_REPEATS; rep++)
        {
            float bid[T_COUNT];
            int new_prio[T_COUNT];
            float next = 70.0f;
            int64_t t0, limit;
            int all_done;

            for (i = 0; i < T_COUNT; i++) bid[i] = 0.0f;
            for (i = 0; i < BENCH_TASKS; i++)
            {
                if (i == k) bid[i] = 90.0f;                /* the most urgent task */
                else { bid[i] = next; next -= 10.0f; }     /* the others: 70, 60, 50 */
            }

            sleep_ms(BENCH_GAP_MS);                        /* everything is calm */
            for (i = 0; i < BENCH_TASKS; i++)
            {
                g_done[i] = 0;
                g_start_ns[i] = 0;
            }

            t0 = now_ns();                                 /* the events arrive NOW */

            if (mode == MODE_AUCTION)
            {
                rank_priorities(bid, new_prio);            /* run the auction ...   */
                apply_priorities(new_prio);                /* ... set the priorities */
            }

            for (i = 0; i < BENCH_TASKS; i++)
                sem_post(&g_sem[i]);                       /* release the 4 handlers */

            limit = t0 + (int64_t)BENCH_TIMEOUT_MS * 1000000LL;
            do
            {
                all_done = 1;
                for (i = 0; i < BENCH_TASKS; i++)
                    if (!g_done[i]) all_done = 0;
                if (!all_done) sleep_ms(1);
            } while (!all_done && now_ns() < limit);

            if (g_done[k])
            {
                g_res[mode][k][rep] = (double)(g_start_ns[k] - t0) / 1000000.0;
            }
            else
            {
                g_res[mode][k][rep] = BENCH_TIMEOUT_MS;
                g_timeouts[mode]++;
            }

            if (!all_done)                                 /* clean up after a timeout */
            {
                for (i = 0; i < BENCH_TASKS; i++)
                    while (sem_trywait(&g_sem[i]) == 0) { }
            }

            if (mode == MODE_AUCTION)                      /* back to the calm state */
            {
                for (i = 0; i < T_COUNT; i++) new_prio[i] = PRIO_BASE;
                apply_priorities(new_prio);
            }
        }
    }
}

/* Adds the round that just finished to the running averages */
static void accumulate_round(void)
{
    int m, k, rep;

    g_run_n += BENCH_REPEATS;
    for (m = 0; m < 2; m++)
    {
        for (k = 0; k < BENCH_TASKS; k++)
        {
            for (rep = 0; rep < BENCH_REPEATS; rep++)
            {
                double v = g_res[m][k][rep];
                g_run_sum[m][k] += v;
                if (v > g_run_worst[m][k]) g_run_worst[m][k] = v;
            }
        }
    }
    g_run_timeouts += g_timeouts[MODE_STATIC] + g_timeouts[MODE_AUCTION];
}

/* Copies the running averages to the snapshot the dashboard reads */
static void publish_latency(int state, int round, int rounds)
{
    int k;

    pthread_mutex_lock(&g_snap_lock);
    g_snap.lat_state = state;
    g_snap.lat_round = round;
    g_snap.lat_rounds = rounds;
    g_snap.lat_checks = g_run_n / BENCH_REPEATS;
    g_snap.lat_timeouts = g_run_timeouts;
    for (k = 0; k < BENCH_TASKS; k++)
    {
        g_snap.lat_static[k]  = g_run_n ? g_run_sum[MODE_STATIC][k] / g_run_n : 0.0;
        g_snap.lat_auction[k] = g_run_n ? g_run_sum[MODE_AUCTION][k] / g_run_n : 0.0;
        g_snap.lat_static_worst[k]  = g_run_worst[MODE_STATIC][k];
        g_snap.lat_auction_worst[k] = g_run_worst[MODE_AUCTION][k];
    }
    pthread_mutex_unlock(&g_snap_lock);
}

static void reset_latency(void)
{
    int m, k;

    for (m = 0; m < 2; m++)
    {
        for (k = 0; k < BENCH_TASKS; k++)
        {
            g_run_sum[m][k] = 0.0;
            g_run_worst[m][k] = 0.0;
        }
    }
    g_run_n = 0;
    g_run_timeouts = 0;
    publish_latency(0, 0, 0);
}

/* Waits for the dashboard to ask for a test, runs it, and publishes the results.
 * Nothing is printed in the console. */
static void *bench_main(void *arg)
{
    int i, r, rounds;

    (void)arg;
    set_prio(pthread_self(), PRIO_MANAGER);

    while (1)
    {
        sleep_ms(100);

        if (g_lat_reset)
        {
            g_lat_reset = 0;
            reset_latency();
        }

        rounds = g_lat_request;
        if (rounds <= 0) continue;
        g_lat_request = 0;

        publish_latency(1, 0, rounds);
        g_bench = 1;                     /* live monitoring pauses */
        sleep_ms(300);                   /* workers move to test mode */

        for (r = 1; r <= rounds; r++)
        {
            g_timeouts[MODE_STATIC] = 0;
            g_timeouts[MODE_AUCTION] = 0;
            run_phase(MODE_STATIC);
            run_phase(MODE_AUCTION);
            accumulate_round();
            publish_latency(1, r, rounds);
        }

        g_bench = 0;                     /* back to live monitoring */
        __sync_synchronize();
        for (i = 0; i < BENCH_TASKS; i++) sem_post(&g_sem[i]);   /* wake the workers */

        publish_latency(0, rounds, rounds);
        g_lat_busy = 0;
    }
    return NULL;
}

/* ---------------- Live dashboard web server ---------------------------------
 * Serves two things:  /      the dashboard page (from dashboard_html.h)
 *                     /data  the current numbers as JSON, 4 times per second
 */
static float safe_f(float x)
{
    if (x != x || x > 1.0e9f || x < -1.0e9f) return 0.0f;   /* NaN or absurd value */
    return x;
}

static int build_json(char *out, int n)
{
    SensorData d;
    Snapshot sn;
    int ready, link, bench, i;
    int len = 0;
    int uptime;

#define J(...) do { if (len < n) { int w_ = snprintf(out + len, (size_t)(n - len), __VA_ARGS__); if (w_ > 0) len += w_; } } while (0)

    pthread_mutex_lock(&g_lock);
    d = g_data;
    ready = g_ready;
    link = g_link;
    pthread_mutex_unlock(&g_lock);

    pthread_mutex_lock(&g_snap_lock);
    sn = g_snap;
    pthread_mutex_unlock(&g_snap_lock);

    bench = g_bench;
    uptime = (int)((now_ns() - g_boot_ns) / 1000000000LL);

    J("{\"link\":%d,\"ready\":%d,\"bench\":%d,\"uptime\":%d,\"mode\":\"%s\",\"cores\":%d,",
      link, ready, bench, uptime, g_live_mode == MODE_STATIC ? "STATIC" : "AUCTION", g_cores);
    J("\"sensors\":{\"gas\":%d,\"vib\":%.2f,\"rot\":%.0f,\"temp\":%.1f,\"dist\":%.1f,\"btn\":%d},",
      d.gas, safe_f(d.vib), safe_f(d.rot), safe_f(d.temp), safe_f(d.dist), d.btn);
    J("\"winner\":%d,\"tasks\":[", sn.winner);
    for (i = 0; i < T_COUNT; i++)
    {
        J("%s{\"name\":\"%s\",\"bid\":%.1f,\"prio\":%d,\"work\":%lu}",
          i ? "," : "", task_name[i], safe_f(sn.bid[i]), sn.prio[i], sn.work[i]);
    }
    J("],\"cfg\":{\"gasNormal\":%.0f,\"gasAlarm\":%.0f,\"gasMax\":%.0f,"
      "\"vibStart\":%.2f,\"vibFull\":%.2f,\"rotStart\":%.0f,\"rotFull\":%.0f,"
      "\"tempStart\":%.0f,\"tempFull\":%.0f,\"distFar\":%.0f,\"distNear\":%.0f,"
      "\"idleBid\":%.0f,\"prioBase\":%d,\"prioMax\":%d,\"alarmBid\":%.0f,"
      "\"staticPrio\":[%d,%d,%d,%d,%d]},",
      MQ135_NORMAL, MQ135_THRESHOLD, MQ135_MAX,
      VIB_START, VIB_FULL, ROT_START, ROT_FULL,
      TEMP_START, TEMP_FULL, DIST_FAR, DIST_NEAR,
      IDLE_BID, PRIO_BASE, PRIO_OVERRIDE + 10, ALARM_BID_MIN,
      static_prio[0], static_prio[1], static_prio[2], static_prio[3], static_prio[4]);
    J("\"lat\":{\"state\":%d,\"round\":%d,\"rounds\":%d,\"checks\":%d,\"timeouts\":%d,\"stat\":[",
      sn.lat_state, sn.lat_round, sn.lat_rounds, sn.lat_checks, sn.lat_timeouts);
    for (i = 0; i < BENCH_TASKS; i++) J("%s%.2f", i ? "," : "", sn.lat_static[i]);
    J("],\"auc\":[");
    for (i = 0; i < BENCH_TASKS; i++) J("%s%.2f", i ? "," : "", sn.lat_auction[i]);
    J("],\"statW\":[");
    for (i = 0; i < BENCH_TASKS; i++) J("%s%.2f", i ? "," : "", sn.lat_static_worst[i]);
    J("],\"aucW\":[");
    for (i = 0; i < BENCH_TASKS; i++) J("%s%.2f", i ? "," : "", sn.lat_auction_worst[i]);
    J("]}}");

#undef J
    return (len < n) ? len : -1;
}

static void send_all(int fd, const char *p, size_t len)
{
    while (len > 0)
    {
        int sent = (int)send(fd, p, len, 0);
        if (sent <= 0) return;
        p += sent;
        len -= (size_t)sent;
    }
}

static void send_header(int fd, const char *status, const char *ctype, size_t blen)
{
    char hdr[256];
    int h = snprintf(hdr, sizeof(hdr),
                     "HTTP/1.0 %s\r\nContent-Type: %s\r\nContent-Length: %lu\r\n"
                     "Cache-Control: no-store\r\nConnection: close\r\n\r\n",
                     status, ctype, (unsigned long)blen);
    send_all(fd, hdr, (size_t)h);
}

static void send_json_reply(int c, const char *status, const char *body)
{
    send_header(c, status, "application/json", strlen(body));
    send_all(c, body, strlen(body));
}

/* Buttons on the dashboard: POST /mode?m=static|auction, /latency/run?rounds=N, /latency/reset */
static void handle_post(int c, const char *path, const char *query)
{
    if (strcmp(path, "/mode") == 0)
    {
        if (g_lat_busy)
            send_json_reply(c, "409 Conflict", "{\"ok\":false,\"error\":\"latency test is running\"}");
        else if (strstr(query, "m=static"))
        {
            g_live_mode = MODE_STATIC;
            send_json_reply(c, "200 OK", "{\"ok\":true}");
        }
        else if (strstr(query, "m=auction"))
        {
            g_live_mode = MODE_AUCTION;
            send_json_reply(c, "200 OK", "{\"ok\":true}");
        }
        else
            send_json_reply(c, "400 Bad Request", "{\"ok\":false,\"error\":\"unknown mode\"}");
    }
    else if (strcmp(path, "/latency/run") == 0)
    {
#if ENABLE_LATENCY_TEST
        const char *r = strstr(query, "rounds=");
        int rounds = r ? atoi(r + 7) : 3;

        if (rounds < 1) rounds = 1;
        if (rounds > 20) rounds = 20;

        if (g_lat_busy)
        {
            send_json_reply(c, "409 Conflict", "{\"ok\":false,\"error\":\"latency test is already running\"}");
        }
        else
        {
            g_lat_busy = 1;
            g_lat_request = rounds;
            send_json_reply(c, "200 OK", "{\"ok\":true}");
        }
#else
        send_json_reply(c, "403 Forbidden", "{\"ok\":false,\"error\":\"latency test is switched off\"}");
#endif
    }
    else if (strcmp(path, "/latency/reset") == 0)
    {
        if (g_lat_busy)
        {
            send_json_reply(c, "409 Conflict", "{\"ok\":false,\"error\":\"latency test is running\"}");
        }
        else
        {
            g_lat_reset = 1;
            send_json_reply(c, "200 OK", "{\"ok\":true}");
        }
    }
    else
    {
        send_json_reply(c, "404 Not Found", "{\"ok\":false,\"error\":\"unknown request\"}");
    }
}

/* Answers one browser request, then closes the connection */
static void handle_client(int c)
{
    char req[1024], method[8], path[128];
    char json[4096];
    char *query;
    int got;
    struct timeval tv;

    tv.tv_sec = 1;
    tv.tv_usec = 0;
    setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    got = (int)recv(c, req, sizeof(req) - 1, 0);
    if (got > 0)
    {
        req[got] = '\0';
        method[0] = '\0';
        path[0] = '\0';
        sscanf(req, "%7s %127s", method, path);

        query = strchr(path, '?');          /* split "/mode?m=static" into path and query */
        if (query != NULL)
            *query++ = '\0';
        else
            query = path + strlen(path);    /* empty query */

        if (strcmp(method, "POST") == 0)
        {
            handle_post(c, path, query);
        }
        else if (strcmp(path, "/data") == 0)
        {
            int len = build_json(json, (int)sizeof(json));
            if (len > 0)
            {
                send_header(c, "200 OK", "application/json", (size_t)len);
                send_all(c, json, (size_t)len);
            }
            else
            {
                send_header(c, "500 Internal Server Error", "text/plain", 0);
            }
        }
        else if (strcmp(path, "/") == 0 || strcmp(path, "/index.html") == 0)
        {
            size_t total = 0;
            int k;
            for (k = 0; DASHBOARD_PARTS[k] != NULL; k++) total += strlen(DASHBOARD_PARTS[k]);
            send_header(c, "200 OK", "text/html; charset=utf-8", total);
            for (k = 0; DASHBOARD_PARTS[k] != NULL; k++)
                send_all(c, DASHBOARD_PARTS[k], strlen(DASHBOARD_PARTS[k]));
        }
        else if (strcmp(path, "/favicon.ico") == 0)
        {
            send_header(c, "204 No Content", "text/plain", 0);
        }
        else
        {
            send_header(c, "404 Not Found", "text/plain", 0);
        }
    }
    close(c);
}

/* One short-lived thread per connection. Browsers open idle "pre-connections";
 * handling each one in its own thread stops them from blocking real requests. */
static void *client_main(void *arg)
{
    int c = *(int *)arg;
    free(arg);
    set_prio(pthread_self(), PRIO_HTTP);
    handle_client(c);
    return NULL;
}

static void *http_main(void *arg)
{
    int srv, opt = 1;
    struct sockaddr_in addr;
    pthread_attr_t attr;

    (void)arg;
    set_prio(pthread_self(), PRIO_HTTP);

    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);

    srv = socket(AF_INET, SOCK_STREAM, 0);
    if (srv == -1)
    {
        perror("dashboard socket");
        return NULL;
    }
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(HTTP_PORT);

    if (bind(srv, (struct sockaddr *)&addr, sizeof(addr)) == -1 || listen(srv, 16) == -1)
    {
        perror("dashboard bind/listen (is another copy still running?)");
        close(srv);
        return NULL;
    }
    printf("Dashboard ready: open  http://<IP address of this QNX machine>:%d  in a browser\n", HTTP_PORT);

    while (1)
    {
        pthread_t t;
        int *fd = (int *)malloc(sizeof(int));
        int c = accept(srv, NULL, NULL);

        if (c == -1 || fd == NULL)
        {
            if (c != -1) close(c);
            free(fd);
            continue;
        }
        *fd = c;
        if (pthread_create(&t, &attr, client_main, fd) != 0)
        {
            close(c);
            free(fd);
        }
    }
    return NULL;
}

/* ---------------- main: TCP server ------------------------------------------ */
int main(void)
{
    int server_fd, client_fd;
    int opt = 1;
    int i;
    pthread_t auct;

    struct sockaddr_in server_addr, client_addr;
    socklen_t client_len;
    char buffer[BUFFER_SIZE];

    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);            /* a browser closing early must not stop the program */
    g_boot_ns = now_ns();
    g_cores = (int)sysconf(_SC_NPROCESSORS_ONLN);
    if (g_cores < 1) g_cores = 1;

    for (i = 0; i < BENCH_TASKS; i++) sem_init(&g_sem[i], 0, 0);

    /* Start the worker threads first, then raise our own priority */
    for (i = 0; i < T_COUNT; i++)
    {
        if (pthread_create(&g_worker[i], NULL, worker_main, (void *)(long)i) != 0)
        {
            perror("pthread_create worker");
            return EXIT_FAILURE;
        }
    }
    set_prio(pthread_self(), PRIO_MANAGER);

    if (pthread_create(&auct, NULL, auctioneer_main, NULL) != 0)
    {
        perror("pthread_create auctioneer");
        return EXIT_FAILURE;
    }

#if ENABLE_DASHBOARD
    {
        pthread_t web;
        if (pthread_create(&web, NULL, http_main, NULL) != 0)
        {
            perror("pthread_create dashboard");
        }
    }
#endif

#if ENABLE_LATENCY_TEST
    {
        pthread_t bench;
        if (pthread_create(&bench, NULL, bench_main, NULL) != 0)
        {
            perror("pthread_create bench");
        }
    }
#endif

    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1)
    {
        perror("socket");
        return EXIT_FAILURE;
    }
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(PORT);

    if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) == -1)
    {
        perror("bind");
        close(server_fd);
        return EXIT_FAILURE;
    }
    if (listen(server_fd, 5) == -1)
    {
        perror("listen");
        close(server_fd);
        return EXIT_FAILURE;
    }

    printf("QNX auction scheduler started, listening on port %d...\n", PORT);

    while (1)
    {
        client_len = sizeof(client_addr);
        client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd == -1)
        {
            perror("accept");
            continue;
        }

        printf("Sensor board connected from %s\n", inet_ntoa(client_addr.sin_addr));

        int len = 0;

        while (1)
        {
            int bytes = recv(client_fd, buffer + len, BUFFER_SIZE - 1 - len, 0);
            if (bytes <= 0) break;

            len += bytes;
            buffer[len] = '\0';

            char *start = buffer;
            char *nl;

            while ((nl = strchr(start, '\n')) != NULL)
            {
                *nl = '\0';
                if (nl > start && nl[-1] == '\r') nl[-1] = '\0';

                SensorData d;
                if (parse_line(start, &d))
                {
                    on_reading(&d);
                }
                else if (*start != '\0')
                {
                    static int bad = 0;
                    if (bad++ % 50 == 0)
                    {
                        printf("Could not understand this line from the sensor board: \"%s\"\n", start);
                        printf("(Check that the ESP8266 sketch and server.c are the matching versions.)\n");
                    }
                }

                start = nl + 1;
            }

            len -= (int)(start - buffer);
            memmove(buffer, start, len);
            if (len >= BUFFER_SIZE - 1) len = 0;
        }

        printf("Sensor board disconnected\n");
        pthread_mutex_lock(&g_lock);
        g_link = 0;          /* stop bidding on stale data */
        pthread_mutex_unlock(&g_lock);
        close(client_fd);
    }

    return EXIT_SUCCESS;
}
