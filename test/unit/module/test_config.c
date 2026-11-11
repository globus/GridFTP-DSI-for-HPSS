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

static test_status_t
test_setup(void * Arg)
{
    if (!_config_advertise_stage)
        _config_advertise_stage = lookup_symbol("config_advertise_stage");
    return TEST_SUCCESS;
}

struct test_suite TEST_SUITE = {
    .setup = test_setup,
    .test_cases = (struct test_case[]) {
        {"test_advertise_stage", test_advertise_stage},
        {NULL, NULL},
    }
};

void * TEST_SUITE_ARG = NULL;
