/*
 * System includes
 */
#include <errno.h>
#include <strings.h>
#include <stdlib.h>
#include <jansson.h>

/*
 * Globus includes
 */
#include <_globus_gridftp_server.h>

/*
 * Local includes
 */
#include "logging.h"
#include "config.h"
#include "hpss.h"
#include "hpss_error.h"


static globus_result_t
config_parse_json(const char * JsonConfig, config_t * Config)
{
    globus_result_t                     result = GLOBUS_SUCCESS;
    int                                 rc = 0;
    json_t *                            json = NULL;
    json_error_t                        json_error = {0};
    const char *                        authentication_mech = NULL;
    const char *                        authenticator = NULL;
    const char *                        login_name = NULL;
    int                                 uda_checksum = 0;

    json = json_loads(JsonConfig, 0, &json_error);
    if (json == NULL)
    {
        const char *fmt = "Error loading collection storage policy: %s\n";
        size_t msg_len = snprintf(NULL, 0, fmt, json_error.text);
        char msg[msg_len+1];

        snprintf(msg, sizeof(msg), fmt, json_error.text);
        result = GlobusGFSErrorGeneric(msg);
        goto error_load;
    }

    rc = json_unpack_ex(
            json,
            &json_error,
            0,
            "{s:s, s:s, s:s, s:b}",
            "authentication_mech",
            &authentication_mech,
            "authenticator",
            &authenticator,
            "login_name",
            &login_name,
            "uda_checksum",
            &uda_checksum);

    if (rc != 0)
    {
        rc = json_unpack_ex(
                json,
                &json_error,
                0,
                "{s:s, s:s, s:b}",
                "authentication_mech",
                &authentication_mech,
                "authenticator",
                &authenticator,
                "uda_checksum",
                &uda_checksum);
    }

    if (rc != 0)
    {
        const char *fmt = "Error unpacking collection storage policy: %s\n";
        size_t msg_len = snprintf(NULL, 0, fmt, json_error.text);
        char msg[msg_len+1];

        snprintf(msg, sizeof(msg), fmt, json_error.text);

        result = GlobusGFSErrorInternalError(msg);

        goto unpack_fail;
    }

    // If there is no setting, fallback to the default.
    if (login_name == NULL)
        login_name = "hpssftp";

    Config->LoginName = strdup(login_name);
    Config->AuthenticationMech = strdup(authentication_mech);
    Config->Authenticator = strdup(authenticator);
    Config->UDAChecksumSupport = 0;
    Config->UDAChecksumSupport = uda_checksum;

    log_message(
        LOG_TYPE_DEBUG,
        "HPSS Connector loaded with config: %s=%s, %s=%s, %s=%s, %s=%s",
        "LoginName", Config->LoginName,
        "AuthenticationMech", Config->AuthenticationMech,
        "Authenticator", Config->Authenticator,
        "UDAChecksumSupport", Config->UDAChecksumSupport ? "True" : "False");

unpack_fail:
    json_decref(json);
error_load:

    return result;
}


/*
 * Improved staging is advertised in the FEAT response on every storage
 * gateway by default. GLOBUS_GRIDFTP_SERVER_HPSS_ADVERTISE_STAGE=no withholds
 * FEAT STAGE, so new Transfer tasks use standard staging. Set in
 * /etc/gridftp.d/sg.<storage-gateway-id>, it applies to every collection on
 * that storage gateway; set in a file in /etc/gridftp.d whose name has no
 * '.', it applies to every storage gateway on the node. Unset means yes.
 *
 * Transfer tasks already running when the setting changes keep the staging
 * method they started with, improved or standard. For tasks that started with
 * improved staging, the tape facts and the SITE STG* commands stay available
 * when STAGE is not advertised in the FEAT response.
 */
globus_result_t
config_advertise_stage(const char *Value, int *AdvertiseStage)
{
    if (Value == NULL || strcasecmp(Value, "yes") == 0)
    {
        *AdvertiseStage = 1;
        return GLOBUS_SUCCESS;
    }
    if (strcasecmp(Value, "no") == 0)
    {
        *AdvertiseStage = 0;
        return GLOBUS_SUCCESS;
    }

    // The client only sees that the endpoint administrator must fix the
    // configuration; the details go to the log.
    ERROR("Could not start the session because "
          "$GLOBUS_GRIDFTP_SERVER_HPSS_ADVERTISE_STAGE is \"%s\"; "
          "it must be 'yes' or 'no'.",
          Value);
    return HPSSConfigurationError();
}

/*
 * Reading a file's class-of-service information (the details of every storage
 * level) loads HPSS, and improved staging does it once per file when Transfer
 * discovers the files in a retrieval. GLOBUS_GRIDFTP_SERVER_HPSS_COS_LOOKUP_DELAY_MS
 * sets the minimum time between the starts of two of those lookups, so an
 * administrator can slow them down. Unset means 0 (no limit).
 *
 * The cap is 1000 ms because Transfer gives up on a listing that sends nothing
 * for 300 seconds, and the DSI sends a partial reply every 200 entries: at
 * 1000 ms, 200 lookups take at least 200 seconds.
 */
globus_result_t
config_cos_lookup_delay(const char *Value, unsigned int *DelayMs)
{
    unsigned long delay = 0;
    char *        end   = NULL;

    if (Value == NULL)
    {
        *DelayMs = 0;
        return GLOBUS_SUCCESS;
    }

    // strtoul() accepts leading spaces and signs; require digits only.
    if (*Value >= '0' && *Value <= '9')
    {
        errno = 0;
        delay = strtoul(Value, &end, 10);
        if (errno == 0 && *end == '\0' && delay <= 1000)
        {
            *DelayMs = delay;
            return GLOBUS_SUCCESS;
        }
    }

    ERROR("Could not start the session because "
          "$GLOBUS_GRIDFTP_SERVER_HPSS_COS_LOOKUP_DELAY_MS is \"%s\"; "
          "it must be a number of milliseconds from 0 to 1000.",
          Value);
    return HPSSConfigurationError();
}

/*
 * HPSS_API_DEBUG and HPSS_API_DEBUG_PATH change HPSS's default config;
 * GLOBUS_GRIDFTP_SERVER_HPSS_ADVERTISE_STAGE and
 * GLOBUS_GRIDFTP_SERVER_HPSS_COS_LOOKUP_DELAY_MS change ours.
 */
globus_result_t
config_process_env(config_t *Config)
{
    globus_result_t result    = GLOBUS_SUCCESS;
    int             retval    = 0;
    char *          env_value = NULL;
    unsigned int    delay_ms  = 0;
    api_config_t    api_config;

    result = config_advertise_stage(
                 getenv("GLOBUS_GRIDFTP_SERVER_HPSS_ADVERTISE_STAGE"),
                 &Config->AdvertiseStage);
    if (result != GLOBUS_SUCCESS)
        return result;
    if (!Config->AdvertiseStage)
        INFO("Not advertising improved staging: "
             "GLOBUS_GRIDFTP_SERVER_HPSS_ADVERTISE_STAGE is set to 'no'");

    result = config_cos_lookup_delay(
                 getenv("GLOBUS_GRIDFTP_SERVER_HPSS_COS_LOOKUP_DELAY_MS"),
                 &delay_ms);
    if (result != GLOBUS_SUCCESS)
        return result;
    Hpss_SetCosLookupDelay(delay_ms);
    if (delay_ms)
        INFO("Spacing out class-of-service lookups: "
             "GLOBUS_GRIDFTP_SERVER_HPSS_COS_LOOKUP_DELAY_MS is set to %u",
             delay_ms);

    /*
     * Get the current HPSS client configuration.
     */
    retval = Hpss_GetConfiguration(&api_config);
    if (retval != 0)
        return hpss_error_to_globus_result(retval);

    if ((env_value = getenv("HPSS_API_DEBUG")))
        api_config.DebugValue = atoi(env_value);

    if ((env_value = getenv("HPSS_API_DEBUG_PATH")))
        snprintf(api_config.DebugPath, sizeof(api_config.DebugPath), "%s", env_value);

    /* Now set the current HPSS client configuration. */
    api_config.Flags = API_USE_CONFIG;
    retval           = Hpss_SetConfiguration(&api_config);
    if (retval != 0)
        return hpss_error_to_globus_result(retval);

    return GLOBUS_SUCCESS;
}

globus_result_t
config_init(globus_gfs_operation_t Operation, config_t **Config)
{
    char *          config_file_path = NULL;
    globus_result_t result           = GLOBUS_SUCCESS;

    /* Allocate the config struct */
    *Config = malloc(sizeof(config_t));
    if (!*Config)
    {
        result = GlobusGFSErrorMemory("config_t");
        goto cleanup;
    }
    memset(*Config, 0, sizeof(config_t));

    char * config_data = NULL;
    globus_gridftp_server_get_config_data(Operation, "config", &config_data);
    if (!config_data)
    {
        result = GlobusGFSErrorGeneric("Failed to retrieve collection storage policy.");
        goto cleanup;
    }

    result = config_parse_json(config_data, *Config);
    if (result)
        goto cleanup;

    result = config_process_env(*Config);
cleanup:
    if (config_file_path)
        free(config_file_path);
    if (result)
    {
        config_destroy(*Config);
        *Config = NULL;
    }
    return result;
}

void
config_destroy(config_t *Config)
{
    if (Config)
    {
        if (Config->LoginName)
            free(Config->LoginName);
        if (Config->AuthenticationMech)
            free(Config->AuthenticationMech);
        if (Config->Authenticator)
            free(Config->Authenticator);

        free(Config);
    }
}
