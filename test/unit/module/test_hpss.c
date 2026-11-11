/*
 * System includes
 */
#include <stdlib.h>
#include <time.h>

/*
 * HPSS includes
 */
#include <hpss_api.h>

/*
 * Project includes
 */
#include <testing.h>

/*
 * Local includes
 */
#include "driver.h"

/*
 * The HPSS calls behind the wrappers under test. They return at once, so any
 * time spent in a wrapper is its wait.
 */
int
hpss_FileGetXAttributes(
#if HPSS_MAJOR_VERSION == 7 && HPSS_MINOR_VERSION <= 4
    char             * Path,
#else
    const char       * Path,
#endif
    uint32_t           Flags,
    uint32_t           StorageLevel,
    hpss_xfileattr_t * AttrOut)
{
    return 0;
}

int
hpss_FileGetXAttributesHandle(
    const ns_ObjHandle_t * ObjHandle,
    const char           * Path,
    const sec_cred_t     * Ucred,
    uint32_t               Flags,
    uint32_t               StorageLevel,
    hpss_xfileattr_t     * AttrOut)
{
    return 0;
}

static void
(*_set_cos_lookup_delay)(unsigned int DelayMs);

static int
(*_get_xattrs)(
    const char       * Path,
    uint32_t           Flags,
    uint32_t           StorageLevel,
    hpss_xfileattr_t * AttrOut);

static int
(*_get_xattrs_handle)(
    const ns_ObjHandle_t * ObjHandle,
    const char           * Path,
    const sec_cred_t     * Ucred,
    uint32_t               Flags,
    uint32_t               StorageLevel,
    hpss_xfileattr_t     * AttrOut);

#define DELAY_MS 50

static long
elapsed_ms(const struct timespec * Start)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (now.tv_sec - Start->tv_sec) * 1000 +
           (now.tv_nsec - Start->tv_nsec) / 1000000;
}

static void
get_xattrs(uint32_t Flags)
{
    hpss_xfileattr_t attrs;
    ASSERT(_get_xattrs("/file", Flags, 0, &attrs) == 0);
}

static void
get_xattrs_handle(uint32_t Flags)
{
    hpss_xfileattr_t attrs;
    ASSERT(_get_xattrs_handle(NULL, "/file", NULL, Flags, 0, &attrs) == 0);
}

static void
sleep_ms(long Ms)
{
    struct timespec delay = {Ms / 1000, (Ms % 1000) * 1000000};
    nanosleep(&delay, NULL);
}

void
test_no_limit_by_default(void * Arg)
{
    struct timespec start;

    clock_gettime(CLOCK_MONOTONIC, &start);
    get_xattrs(API_GET_STATS_FOR_ALL_LEVELS);
    get_xattrs(API_GET_STATS_FOR_ALL_LEVELS);
    get_xattrs_handle(API_GET_STATS_FOR_ALL_LEVELS);
    ASSERT(elapsed_ms(&start) < DELAY_MS);
}

// The second of two back-to-back lookups waits, whichever wrapper makes them.
void
test_back_to_back_lookups_wait(void * Arg)
{
    struct timespec start;

    _set_cos_lookup_delay(DELAY_MS);

    clock_gettime(CLOCK_MONOTONIC, &start);
    get_xattrs(API_GET_STATS_FOR_ALL_LEVELS | API_GET_XATTRS_NO_BLOCK);
    get_xattrs(API_GET_STATS_FOR_ALL_LEVELS);
    ASSERT(elapsed_ms(&start) >= DELAY_MS);

    clock_gettime(CLOCK_MONOTONIC, &start);
    get_xattrs_handle(API_GET_STATS_FOR_ALL_LEVELS);
    ASSERT(elapsed_ms(&start) >= DELAY_MS / 2);

    _set_cos_lookup_delay(0);
}

// A lookup that comes after the delay has passed doesn't wait.
void
test_spaced_lookups_do_not_wait(void * Arg)
{
    struct timespec start;

    _set_cos_lookup_delay(DELAY_MS);

    get_xattrs(API_GET_STATS_FOR_ALL_LEVELS);
    sleep_ms(DELAY_MS * 2);
    clock_gettime(CLOCK_MONOTONIC, &start);
    get_xattrs(API_GET_STATS_FOR_ALL_LEVELS);
    ASSERT(elapsed_ms(&start) < DELAY_MS / 2);

    sleep_ms(DELAY_MS * 2);
    clock_gettime(CLOCK_MONOTONIC, &start);
    get_xattrs_handle(API_GET_STATS_FOR_ALL_LEVELS);
    ASSERT(elapsed_ms(&start) < DELAY_MS / 2);

    _set_cos_lookup_delay(0);
}

// Calls that don't ask for every storage level neither wait nor count.
void
test_other_lookups_do_not_wait(void * Arg)
{
    struct timespec start;

    _set_cos_lookup_delay(DELAY_MS);

    sleep_ms(DELAY_MS * 2);
    clock_gettime(CLOCK_MONOTONIC, &start);
    get_xattrs(API_GET_XATTRS_NO_BLOCK);
    get_xattrs_handle(0);
    get_xattrs(API_GET_STATS_FOR_ALL_LEVELS);
    get_xattrs(API_GET_XATTRS_NO_BLOCK);
    get_xattrs_handle(0);
    ASSERT(elapsed_ms(&start) < DELAY_MS / 2);

    _set_cos_lookup_delay(0);
}

static test_status_t
test_setup(void * Arg)
{
    if (!_set_cos_lookup_delay)
        _set_cos_lookup_delay = lookup_symbol("Hpss_SetCosLookupDelay");
    if (!_get_xattrs)
        _get_xattrs = lookup_symbol("Hpss_FileGetXAttributes");
    if (!_get_xattrs_handle)
        _get_xattrs_handle = lookup_symbol("Hpss_FileGetXAttributesHandle");
    return TEST_SUCCESS;
}

struct test_suite TEST_SUITE = {
    .setup = test_setup,
    .test_cases = (struct test_case[]) {
        {"test_no_limit_by_default", test_no_limit_by_default},
        {"test_back_to_back_lookups_wait", test_back_to_back_lookups_wait},
        {"test_spaced_lookups_do_not_wait", test_spaced_lookups_do_not_wait},
        {"test_other_lookups_do_not_wait", test_other_lookups_do_not_wait},
        {NULL, NULL},
    }
};

void * TEST_SUITE_ARG = NULL;
