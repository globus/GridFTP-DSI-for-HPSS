#include <stdlib.h>
#include <testing.h>
#include <driver.h>

#include <config.h>

static globus_result_t
(*_config_advertise_stage)(const char * Value, int * AdvertiseStage);

void
test_advertise_stage(void * Arg)
{
    int advertise;

    // Unset means yes
    advertise = -1;
    ASSERT(_config_advertise_stage(NULL, &advertise) == GLOBUS_SUCCESS);
    ASSERT(advertise == 1);

    advertise = -1;
    ASSERT(_config_advertise_stage("yes", &advertise) == GLOBUS_SUCCESS);
    ASSERT(advertise == 1);

    advertise = -1;
    ASSERT(_config_advertise_stage("no", &advertise) == GLOBUS_SUCCESS);
    ASSERT(advertise == 0);

    // Case does not matter
    advertise = -1;
    ASSERT(_config_advertise_stage("YES", &advertise) == GLOBUS_SUCCESS);
    ASSERT(advertise == 1);

    advertise = -1;
    ASSERT(_config_advertise_stage("No", &advertise) == GLOBUS_SUCCESS);
    ASSERT(advertise == 0);

    // Anything else fails and leaves the setting alone
    advertise = -1;
    ASSERT(_config_advertise_stage("", &advertise) != GLOBUS_SUCCESS);
    ASSERT(_config_advertise_stage("off", &advertise) != GLOBUS_SUCCESS);
    ASSERT(_config_advertise_stage("0", &advertise) != GLOBUS_SUCCESS);
    ASSERT(_config_advertise_stage("yes ", &advertise) != GLOBUS_SUCCESS);
    ASSERT(advertise == -1);
}

static globus_result_t
(*_config_cos_lookup_delay)(const char * Value, unsigned int * DelayMs);

void
test_cos_lookup_delay(void * Arg)
{
    unsigned int delay;

    // Unset means no delay
    delay = 7;
    ASSERT(_config_cos_lookup_delay(NULL, &delay) == GLOBUS_SUCCESS);
    ASSERT(delay == 0);

    delay = 7;
    ASSERT(_config_cos_lookup_delay("0", &delay) == GLOBUS_SUCCESS);
    ASSERT(delay == 0);

    ASSERT(_config_cos_lookup_delay("100", &delay) == GLOBUS_SUCCESS);
    ASSERT(delay == 100);

    ASSERT(_config_cos_lookup_delay("1000", &delay) == GLOBUS_SUCCESS);
    ASSERT(delay == 1000);

    // Anything else fails and leaves the setting alone
    delay = 7;
    ASSERT(_config_cos_lookup_delay("1001", &delay) != GLOBUS_SUCCESS);
    ASSERT(_config_cos_lookup_delay("-1", &delay) != GLOBUS_SUCCESS);
    ASSERT(_config_cos_lookup_delay("+5", &delay) != GLOBUS_SUCCESS);
    ASSERT(_config_cos_lookup_delay(" 5", &delay) != GLOBUS_SUCCESS);
    ASSERT(_config_cos_lookup_delay("5 ", &delay) != GLOBUS_SUCCESS);
    ASSERT(_config_cos_lookup_delay("5ms", &delay) != GLOBUS_SUCCESS);
    ASSERT(_config_cos_lookup_delay("", &delay) != GLOBUS_SUCCESS);
    ASSERT(_config_cos_lookup_delay("abc", &delay) != GLOBUS_SUCCESS);
    ASSERT(_config_cos_lookup_delay("99999999999999999999", &delay) != GLOBUS_SUCCESS);
    ASSERT(delay == 7);
}

static test_status_t
test_setup(void * Arg)
{
    if (!_config_advertise_stage)
        _config_advertise_stage = lookup_symbol("config_advertise_stage");
    if (!_config_cos_lookup_delay)
        _config_cos_lookup_delay = lookup_symbol("config_cos_lookup_delay");
    return TEST_SUCCESS;
}

struct test_suite TEST_SUITE = {
    .setup = test_setup,
    .test_cases = (struct test_case[]) {
        {"test_advertise_stage", test_advertise_stage},
        {"test_cos_lookup_delay", test_cos_lookup_delay},
        {NULL, NULL},
    }
};

void * TEST_SUITE_ARG = NULL;
