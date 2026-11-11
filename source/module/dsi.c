/* Identifies the origin build so installed libraries are self-describing.
 * Query:
 *   strings /usr/lib64/libglobus_gridftp_server_hpss_real.so | grep HPSS_DSI_ORIGIN
 * Example: HPSS_DSI_ORIGIN: globus-gridftp-server-hpss-2.27.hpss11.3.rhel9.6 */
static const char dsi_package_origin[] __attribute__((used)) =
    "HPSS_DSI_ORIGIN: " PACKAGE "-" VERSION "." HPSS_TAG "." DISTRO_TAG;

/*
 * System includes
 */
#include <string.h>
#include <stdlib.h>

/*
 * Globus includes
 */
#include <_globus_gridftp_server.h>

/*
 * Local includes
 */
#include "authenticate.h"
#include "commands.h"
#include "logging.h"
#include "config.h"
#include "fixups.h"
#include "stage.h"
#include "retr.h"
#include "stat.h"
#include "stor.h"
#include "hpss.h"
#include "cksm.h"

// On initalization of the DSI, this is passed to globus_gridftp_server_finished_session_start()
// and is returned by gridftp to each of the DSI callbacks. This allows us to pass configuration
// and state between callbacks.
struct dsi_user_arg
{
    config_t * config;
#if (HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9
    batch_stage_t * batch_stage;
#endif
};
typedef struct dsi_user_arg dsi_user_arg_t;


static void
set_logging_task_id(globus_gfs_operation_t Operation)
{
    char * task_id = NULL;
    globus_gridftp_server_get_task_id(Operation, &task_id);
    logging_set_taskid(task_id);
    if (task_id)
        free(task_id);
}

void
dsi_init(globus_gfs_operation_t     Operation,
         globus_gfs_session_info_t *SessionInfo)
{
    globus_result_t  result   = GLOBUS_SUCCESS;
    dsi_user_arg_t * user_arg = NULL;
    char           * home     = NULL;
    sec_cred_t       user_cred;

    logging_init();
    logging_set_user(SessionInfo->username);

    /*
     * Verify the HPSS version.
     *
     * HPSS_MAJOR_VERSION could be either double digits, ie 07 for pre HPSS 8.x or
     * single digit, ie 8, for HPSS 8.x and later.
     */
#define STRINGIFY(x) #x
#define TOSTRING(x) STRINGIFY(x)
    // Runtime version string
    char * version_string = Hpss_BuildLevelString();
    char * major = NULL;
    char * minor = NULL;

    if (version_string != NULL)
    {
        major = strtok(version_string, ".");
	if (major != NULL)
            minor = strtok(NULL, ".");
    }

    if (version_string == NULL ||
        major == NULL ||
        minor == NULL ||
        atoi(major) != HPSS_MAJOR_VERSION ||
        atoi(minor) != HPSS_MINOR_VERSION)
    {
        // strtok() has cut version_string at the first '.'
        ERROR("The HPSS connector was not built for this version of HPSS. "
              "Runtime version is %s%s%s. Buildtime version was %d.%d",
              major ? major : "NULL",
              minor ? "." : "",
              minor ? minor : "",
              HPSS_MAJOR_VERSION,
              HPSS_MINOR_VERSION);
        free(version_string);
        result  = HPSSWrongVersion();
        goto cleanup;
    }
    free(version_string);

#if (HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9
    /*
     * Declare the tape facts that STAGE sorts on, so FEAT lists them and
     * clients can select them with OPTS MLST. stat_tape_facts_path() and
     * stat_tape_facts_handle() supply the values. They are declared even when
     * STAGE is not advertised (see config_advertise_stage()).
     */
    result = globus_gridftp_server_set_mlst_facts(Operation,
                                                  "X.tape.id;X.tape.sec;X.tape.off;");
    if (result != GLOBUS_SUCCESS)
        goto cleanup;
#endif // (HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9

    /*
     * Allocate the user arg structure.
     */
    user_arg = calloc(1, sizeof(dsi_user_arg_t));
    if (!user_arg)
    {
        result = GlobusGFSErrorMemory("dsi_user_arg_t");
        goto cleanup;
    }

    /*
     * Read in the config.
     */
    result = config_init(Operation, &user_arg->config);
    if (result)
        goto cleanup;

#if (HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9
    /*
     * Enable the 'STAGE' FEAT so Transfer knows we support improved staging,
     * unless the admin turned it off (see config_advertise_stage()).
     */
    if (user_arg->config->AdvertiseStage)
    {
        const char * feat_stage_value = "sort:X.tape.id,X.tape.sec,X.tape.off;";
        result = globus_gridftp_server_set_staging_support(Operation,
                                                           feat_stage_value);
        if (result != GLOBUS_SUCCESS)
            goto cleanup;
    }
#endif // (HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9

    /* Now authenticate. */
    result = authenticate(user_arg->config->LoginName,
                          user_arg->config->AuthenticationMech,
                          user_arg->config->Authenticator,
                          SessionInfo->username);
    if (result != GLOBUS_SUCCESS)
        goto cleanup;

    /*
     * Pulling the HPSS directory from the user's credential will support
     * sites that use HPSS LDAP.
     */
    int retval = Hpss_GetThreadUcred(&user_cred);
    if (retval)
    {
        result = hpss_error_to_globus_result(retval);
        goto cleanup;
    }

    home = strdup(user_cred.Directory);
    if (!home)
    {
        result = GlobusGFSErrorMemory("home directory");
        goto cleanup;
    }

    result = commands_init(Operation);

cleanup:
    /*
     * Inform the server that we are done. If we do not pass in a username, the
     * server will use the name we mapped to with GSI. If we do not pass in a
     * home directory, the server will (1) look it up if we are root or
     * (2) leave it as the unprivileged user's home directory.
     *
     * As far as I can tell, the server keeps a pointer to home_directory and
     * frees it when it is done.
     */
    globus_gridftp_server_finished_session_start(Operation,
                                                 result,
                                                 result ? NULL : user_arg,
                                                 NULL, // username
                                                 result ? NULL : home);

    if (result)
    {
        if (user_arg)
        {
            if (user_arg->config)
                config_destroy(user_arg->config);
            free(user_arg);
        }
        if (home)
            free(home);

    }
}

void
dsi_destroy(void *UserArg)
{
    dsi_user_arg_t * user_arg = UserArg;

    if (user_arg)
    {
        if (user_arg->config)
            config_destroy(user_arg->config);
#if (HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9
        free(user_arg->batch_stage);
#endif
        free(user_arg);
    }
}

void
dsi_send(globus_gfs_operation_t      Operation,
         globus_gfs_transfer_info_t *TransferInfo,
         void *                      UserArg)
{
    set_logging_task_id(Operation);

    // Defering the INFO() call until inside of retr() since it has the
    // critical information.
    retr(Operation, TransferInfo);
}

static void
dsi_recv(globus_gfs_operation_t      Operation,
         globus_gfs_transfer_info_t *TransferInfo,
         void *                      UserArg)
{
    dsi_user_arg_t * user_arg = UserArg;

    set_logging_task_id(Operation);

    // Defering the INFO() call until inside of stor() since it has the
    // critical information.
    stor(Operation, TransferInfo, user_arg->config->UDAChecksumSupport);
}

void
dsi_command(globus_gfs_operation_t     Operation,
            globus_gfs_command_info_t *CommandInfo,
            void *                     UserArg)
{
    globus_result_t result;
    dsi_user_arg_t * user_arg = UserArg;

    set_logging_task_id(Operation);

    commands_callback Callback = globus_gridftp_server_finished_command;

    switch (CommandInfo->command)
    {
    case GLOBUS_GFS_CMD_RMD:
        INFO("Removing directory %s", CommandInfo->pathname);
        result = commands_rmdir(CommandInfo->pathname);
        result = fixup_rmd(CommandInfo->pathname, result);
        globus_gridftp_server_finished_command(Operation, result, NULL);
        break;
    case GLOBUS_GFS_CMD_MKD:
        INFO("Creating directory %s", CommandInfo->pathname);
        result = commands_mkdir(CommandInfo);
        globus_gridftp_server_finished_command(Operation, result, NULL);
        break;
    case GLOBUS_GFS_CMD_DELE:
        INFO("Deleting %s", CommandInfo->pathname);
        result = commands_unlink(CommandInfo);
        globus_gridftp_server_finished_command(Operation, result, NULL);
        break;
    case GLOBUS_GFS_CMD_RNTO:
        INFO("Renaming %s to %s",
             CommandInfo->from_pathname,
             CommandInfo->pathname);
        result = commands_rename(CommandInfo);
        globus_gridftp_server_finished_command(Operation, result, NULL);
        break;
    case GLOBUS_GFS_CMD_RNFR:
        break;
    case GLOBUS_GFS_CMD_SITE_CHMOD:
        // TODO: CHMOD is not used by Transfer.
        INFO("Changing permissions on %s to %.3o",
             CommandInfo->pathname,
             CommandInfo->chmod_mode);
        result = commands_chmod(CommandInfo);
        globus_gridftp_server_finished_command(Operation, result, NULL);
        break;
    case GLOBUS_GFS_CMD_SITE_UTIME:
        INFO("Setting access and modification times on %s to %ld",
             CommandInfo->pathname,
             CommandInfo->utime_time);
        result = commands_utime(CommandInfo);
        globus_gridftp_server_finished_command(Operation, result, NULL);
        break;
    case GLOBUS_GFS_CMD_SITE_SYMLINKFROM:
        break;
    case GLOBUS_GFS_CMD_SITE_SYMLINK:
        INFO("Creating symlink %s to %s",
             CommandInfo->from_pathname,
             CommandInfo->pathname);
        result = commands_symlink(CommandInfo);
        globus_gridftp_server_finished_command(Operation, result, NULL);
        break;
    case GLOBUS_GFS_CMD_CKSM:
        INFO("Get checksum of %s", CommandInfo->pathname);
        cksm(Operation, CommandInfo, user_arg->config->UDAChecksumSupport, Callback);
        break;
    case GLOBUS_GFS_HPSS_CMD_SITE_STAGE:
        INFO("Staging %s", CommandInfo->pathname);
        stage(Operation, CommandInfo, Callback);
        break;
    case GLOBUS_GFS_CMD_TRNC:
        // TODO: I don't think Transfer uses this command
        INFO("Truncating %s", CommandInfo->pathname);
        result = commands_truncate(CommandInfo);
        globus_gridftp_server_finished_command(Operation, result, NULL);
        break;

#if (HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9
// This will keep GCS from complaining about the switch statement
// dsi.c:271:5: warning: case value ‘4100’ not in enumerated type ‘globus_gfs_command_type_t’ {aka ‘enum globus_gfs_command_type_e’} [-Wswitch]
//      case GLOBUS_GFS_HPSS_CMD_SITE_STGCHK:
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wswitch"

    case GLOBUS_GFS_HPSS_CMD_SITE_STGBEGIN:
        INFO("Begin bulk stage");
        stgbegin(Operation, CommandInfo, &user_arg->batch_stage, Callback);
        break;
    case GLOBUS_GFS_HPSS_CMD_SITE_STGFILE:
        INFO("Bulk stage file %s", CommandInfo->pathname);
        stgfile(Operation, CommandInfo, user_arg->batch_stage, Callback);
        break;
    case GLOBUS_GFS_HPSS_CMD_SITE_STGEND:
        INFO("End bulk stage");
        stgend(Operation, CommandInfo, &user_arg->batch_stage, Callback);
        break;
    case GLOBUS_GFS_HPSS_CMD_SITE_STGCHK:
        INFO("Check stage status of %s", CommandInfo->pathname);
        stgchk(Operation, CommandInfo, Callback);
        break;

#pragma GCC diagnostic pop
#endif // (HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9

    default:
        globus_gridftp_server_finished_command(
            Operation,
            GlobusGFSErrorGeneric("Not Supported"),
            NULL);
    }
}

/*
 * Tape facts (X.tape.id, X.tape.sec, X.tape.off) let Transfer order stage
 * requests, but each one costs an HPSS all-levels attribute lookup. Looking
 * them up for every file stat would also slow the internal stats for SIZE,
 * MDTM, CWD, checksums and fixups. Instead, the server says which facts the
 * client asked for (GLOBUS_GFS_OP_INFO_REQUESTED_FACTS) and takes them with
 * each entry through globus_gridftp_server_finished_stat_ext(), so they are
 * looked up only for MLST/MLSC replies that will show them. The server only
 * reports facts this DSI declared with globus_gridftp_server_set_mlst_facts(),
 * all of which are tape facts, so any requested fact means a lookup.
 */
static globus_bool_t
_tape_facts_requested(globus_gfs_operation_t   Operation,
                      globus_gfs_stat_info_t * StatInfo)
{
    const char * requested = NULL;

    if (StatInfo->op_info == NULL)
        return GLOBUS_FALSE;
    if (globus_gridftp_server_query_op_info(Operation,
                                            StatInfo->op_info,
                                            GLOBUS_GFS_OP_INFO_REQUESTED_FACTS,
                                            &requested) != GLOBUS_SUCCESS)
        return GLOBUS_FALSE;
    return requested != NULL;
}

/*
 * One entry's tape facts, or NULL. Only regular files that are not
 * resolved symlinks have them. A failed lookup only costs the facts for
 * that entry; the stat reply itself still succeeds. The caller frees the
 * result.
 */
static char *
_get_tape_facts(globus_gfs_stat_t     * GFSStat,
                const ns_ObjHandle_t  * ParentHandle,
                const char            * Pathname)
{
    char *          tape_facts = NULL;
    globus_result_t result;

    if (!S_ISREG(GFSStat->mode) || GFSStat->symlink_target != NULL)
        return NULL;

    if (ParentHandle)
        result = stat_tape_facts_handle(ParentHandle, GFSStat->name, &tape_facts);
    else
        result = stat_tape_facts_path(Pathname, &tape_facts);

    if (result != GLOBUS_SUCCESS)
    {
        DEBUG("Could not look up the tape facts of %s", GFSStat->name);
        return NULL;
    }
    return tape_facts;
}

/*
 * Sends GFSStatArray with each file's tape facts. If the entries can't be
 * allocated, they go out without facts.
 */
static void
_finished_stat_with_tape_facts(globus_gfs_operation_t  Operation,
                               globus_gfs_stat_t     * GFSStatArray,
                               uint32_t                ArrayLength,
                               const ns_ObjHandle_t  * ParentHandle,
                               const char            * Pathname,
                               globus_bool_t           Final)
{
    globus_gfs_stat_ext_t * ext_array = calloc(ArrayLength, sizeof(*ext_array));

    if (ext_array == NULL)
    {
        DEBUG("Out of memory; sending the stat entries without tape facts");
        globus_gridftp_server_finished_stat_ext(Operation,
                                                GLOBUS_SUCCESS,
                                                (globus_gfs_stat_ext_t *)GFSStatArray,
                                                ArrayLength,
                                                sizeof(globus_gfs_stat_t),
                                                Final);
        return;
    }

    for (uint32_t i = 0; i < ArrayLength; i++)
    {
        ext_array[i].stat  = GFSStatArray[i];
        ext_array[i].facts = _get_tape_facts(&GFSStatArray[i], ParentHandle, Pathname);
    }

    globus_gridftp_server_finished_stat_ext(Operation,
                                            GLOBUS_SUCCESS,
                                            ext_array,
                                            ArrayLength,
                                            sizeof(globus_gfs_stat_ext_t),
                                            Final);

    for (uint32_t i = 0; i < ArrayLength; i++)
        free(ext_array[i].facts);
    free(ext_array);
}

struct _stat_dir_cb_arg {
    globus_gfs_operation_t   Operation;
    globus_gfs_stat_info_t * StatInfo;
    globus_bool_t            WantTapeFacts;
    globus_bool_t            HaveDirHandle;
    hpss_fileattr_t          DirAttrs;
};

static globus_result_t
_stat_dir_callback(globus_gfs_stat_t * GFSStatArray,
                   uint32_t            ArrayLength,
                   uint32_t            End,
                   void              * CallbackArg)
{
    struct _stat_dir_cb_arg * cb_arg = CallbackArg;

    globus_result_t result;
    result = fixup_stat_directory(cb_arg->StatInfo->pathname,
                                  GFSStatArray,
                                  &ArrayLength);

    if (result != GLOBUS_SUCCESS)
        return result;

    // One directory lookup per listing lets each entry's lookup use the
    // parent handle instead of walking the full path.
    if (cb_arg->WantTapeFacts && !cb_arg->HaveDirHandle)
    {
        int retval = Hpss_FileGetAttributes(cb_arg->StatInfo->pathname,
                                            &cb_arg->DirAttrs);
        if (retval == HPSS_E_NOERROR)
            cb_arg->HaveDirHandle = GLOBUS_TRUE;
        else
            cb_arg->WantTapeFacts = GLOBUS_FALSE;
    }

    if (cb_arg->WantTapeFacts)
        _finished_stat_with_tape_facts(cb_arg->Operation,
                                       GFSStatArray,
                                       ArrayLength,
                                       &cb_arg->DirAttrs.ObjectHandle,
                                       NULL,
                                       End ? GLOBUS_TRUE : GLOBUS_FALSE);
    else if (!End)
        globus_gridftp_server_finished_stat_partial(cb_arg->Operation,
                                                    GLOBUS_SUCCESS,
                                                    GFSStatArray,
                                                    ArrayLength);
    else 
        globus_gridftp_server_finished_stat(cb_arg->Operation,
                                            result,
                                            GFSStatArray,
                                            ArrayLength);

    return GLOBUS_SUCCESS;
}

void
dsi_stat(globus_gfs_operation_t   Operation,
         globus_gfs_stat_info_t * StatInfo,
         void *                   UserArg)
{
    globus_result_t   result = GLOBUS_SUCCESS;

    set_logging_task_id(Operation);

    if (StatInfo->file_only)
    {
        INFO("Getting attributes of %s", StatInfo->pathname);

        globus_gfs_stat_t gfs_stat;

        switch (StatInfo->use_symlink_info)
        {
        case 0:
            result = stat_object(StatInfo->pathname, &gfs_stat);
            result = fixup_stat_object(StatInfo->pathname, result, &gfs_stat);
            break;
        default:
            result = stat_link(StatInfo->pathname, &gfs_stat);
            break;
        }

        if (result == GLOBUS_SUCCESS && _tape_facts_requested(Operation, StatInfo))
            _finished_stat_with_tape_facts(Operation,
                                           &gfs_stat,
                                           1,
                                           NULL,
                                           StatInfo->pathname,
                                           GLOBUS_TRUE);
        else
            globus_gridftp_server_finished_stat(Operation, result, &gfs_stat, 1);
        if (result == GLOBUS_SUCCESS)
            stat_destroy(&gfs_stat);
        return;
    }

    /*
     * Directory listing.
     */
    INFO("Listing directory %s", StatInfo->pathname);

    struct _stat_dir_cb_arg cb_arg;
    memset(&cb_arg, 0, sizeof(cb_arg));
    cb_arg.Operation     = Operation;
    cb_arg.StatInfo      = StatInfo;
    cb_arg.WantTapeFacts = _tape_facts_requested(Operation, StatInfo);
    result = stat_directory(StatInfo->pathname, _stat_dir_callback, &cb_arg);

    // Error path. Success path is handled in the callback to avoid some
    // timing issues.
    if (result != GLOBUS_SUCCESS)
        globus_gridftp_server_finished_stat(Operation, result, NULL, 0);
}

void
_force_process_exit(void * arg)
{
    DEBUG("Forcing process exit");
    _exit(1);
}

void
dsi_trev(globus_gfs_event_info_t *           event_info,
         void *                              user_arg)
{
    switch (event_info->type)
    {
    case GLOBUS_GFS_EVENT_TRANSFER_ABORT:
        DEBUG("Abort received, forcing process exit in 10 seconds");
        globus_reltime_t timer;
        GlobusTimeReltimeSet(timer, 10, 0);
        globus_callback_register_oneshot(
            NULL,
            &timer,
            _force_process_exit,
            NULL);
        break;
    default:
        break;
    }
}

globus_gfs_storage_iface_t hpss_dsi_iface = {
    /* Descriptor       */
    GLOBUS_GFS_DSI_DESCRIPTOR_SENDER | GLOBUS_GFS_DSI_DESCRIPTOR_BLOCKING |
        GLOBUS_GFS_DSI_DESCRIPTOR_REQUIRES_ORDERED_DATA,

    dsi_init,    /* init_func        */
    dsi_destroy, /* destroy_func     */
    NULL,        /* list_func        */
    dsi_send,    /* send_func        */
    dsi_recv,    /* recv_func        */
    dsi_trev,    /* trev_func        */
    NULL,        /* active_func      */
    NULL,        /* passive_func     */
    NULL,        /* data_destroy     */
    dsi_command, /* command_func     */
    dsi_stat,    /* stat_func        */
    NULL,        /* set_cred_func    */
    NULL,        /* buffer_send_func */
    NULL,        /* realpath_func    */
};
