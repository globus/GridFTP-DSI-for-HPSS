/*
 * System includes
 */
#include <sys/select.h>
#include <assert.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/*
 * Local includes
 */
#include "hpss_log.h"
#include "logging.h"
#include "stage.h"
#include "utils.h"
#include "hpss.h"

/*
 *
 * The staging code in this DSI has gone through several iterations over the years
 * to adjust as admins of different HPSS configurations find issues at their sites.
 * Use this space to record the detailed history of staging with this DSI so that
 * we know why we are heading in the direction we are heading.
 *
 *                      ********** STAGING VERSION 1 **********
 *
 * BACKGROUND: The Globus Transfer service drives the staging requests when a
 * retrieve task is submitted for an HPSS endpoint/collection. The Transfer service
 * connects via GridFTP and issues N (<=64) stage requests. Transfer's expectations
 * on the response to the stage request are:
 *
 * - respond that the file is on disk
 * - respond that the file is on a tape-only cos
 * - respond that the file is being retrieved from archive
 *
 * The Transfer service does not keep any state about the staging process other than
 * which files are reported as on-disk or tape-only. When one or more of the N files
 * are known to be on disk, the staging GridFTP connection is terminated and a new 
 * GridFTP connection is created for transferring the on-disk files. During those
 * transfers, the remaining M files will continue to stage. Once the transfers are
 * complete, the GridFTP transfer connection terminates, a new GridFTP staging
 * session begins with N files; Transfer will backfill the stage queue with new
 * files to replace those that have transferred successfully.
 *
 * Transfer uses the stage command by polling; it will continue to issue the command
 * for a file until it becomes resident. It is the DSI's responsibility to make sure
 * the re-issue of stage commands does not cause any problems.
 *
 * In our first attempt (very early on, possibly pre-release), the DSI used
 * hpss_Open(O_NONBLOCK) and hpss_Stage(BFS_ASYNCH_CALL). However, that caused us to
 * block in hpss_Close(). Given the transient use of the GridFTP staging process by
 * Transfer, this was a real issue; the GridFTP processes could not exit until every
 * file had been staged.
 *
 * So we used hpss_StageCallBack() to avoid blocking. We would (1) check file
 * residency and (2) issue hpss_StageCallBack() if the file was not on disk. This caused
 * two new issues:
 *
 * 1) We did not supply a callback address to hpss_StageCallBack() because the GridFTP
 * process is transient and we wouldn't be around to receive it. This caused HPSS
 * monitors to go red-ball-of-doom. So we provided a hack to blackhole the callback
 * requests using 'nc' run from outside of the DSI.
 *
 * HPSS 11.3 added the BFS_NO_CB stage flag: HPSS keeps the stage status but
 * doesn't report the result to the callback address. From HPSS 11.3 the DSI
 * stages with BFS_NO_CB and passes only the callback ID, which HPSS still
 * needs to report the stage status. ASYNC_CALLBACK_ADDR is ignored, so the
 * 'nc' blackhole is only needed with older HPSS.
 *
 * 2) The reuse of hpss_StageCallBack() caused the core server to run out of threads;
 * every stage request, even for the same file, was occupying a new thread. HPSS patched
 * the core server to consolidate threads to reduce thread count (or something to that
 * extent).
 *
 * Life was good, however, a HPSS site admin noticed that even though the core server
 * thread count was under control, RTMU (real time monitor) had a ridiculous number of
 * entries for the same file. This made the RTMU unmanageable. So in order to avoid
 * duplicate stage requests, the DSI started to use hpss_GetAsyncStatus() which allows us
 * to check if a stage request already exists for the tuple (request ID, bitfile ID).
 * Since the GridFTP process is transient and Transfer does not keep state, the 
 * request ID had to be predictable so I tested with a hardcoded request ID and it seemed
 * to do the trick; admins were happy that RTMU was no longer overloaded with requests.
 *
 * But there is always some catch. NERSC reported in Version 2.16 on HPSS 7.4.3 that it
 * would take hours before the first stage request would show up in RTMU for a given task.
 * Looking into the debug logs, turns out that (at least on 7.4.3), the constant request
 * ID was gating stage requests between _all_ current HPSS transfer retrieve tasks. So
 * their endpoint was only staging 1-3 files at a time across _all_ tasks.
 *
 * Since the Transfer service does not keep state, we need a way to produce independent
 * but predictable request IDs per file per task in order to avoid gating stage requests
 * and to give the DSI a way to query for existing stage requests for a (task, file) tuple.
 * This version of staging does that by computing a request ID based on information known
 * to the DSI at stage time:
 *
 * - The task ID is a UUID supplied by Transfer and is unique to this user's task
 * - The bitfile's ID which is unique to this file.
 *
 * We xor specific contents of the bitfile ID with the Transfer task ID to produce a
 * seemingly-random-but-predictable request ID that is hopefully unique to this
 * (task,file) tuple.
 *
 *            ********** STAGING VERSION 2 (BATCH STAGING) **********
 *
 * Version 2.27 introduced batch staging via the STGBEGIN/STGFILE/STGEND/STGCHK commands.
 * This new implementation makes all staging requests using the Transfer task ID as the
 * stage request's callback ID. HPSS then responds with the request ID of the stage request,
 * which coincidentally is equal to the callback ID in current versions of HPSS. The stage
 * request ID (ie. Transfer task ID) is then passed back to Transfer and then returned in
 * calls to STGCHK.
 *
 * Using the Transfer task ID as the callback ID should give us the added benefit of all
 * stage requests for the Transfer task appearing under the Task ID in rtmu.
 *
 * Initial support for this new staging paradigm is supported by the DSI for HPSS 9.3+.
 *
 * From HPSS 11.3, batch stage requests also use BFS_NO_CB (see above), and STGCHK
 * checks each file with hpss_GetAsyncStatus(), as SITE STAGE does. HPSS 11.3
 * deprecates hpss_GetBatchAsynchStatus(); its replacement,
 * hpss_GetCallbackStatus(), returns every request under the callback ID, which
 * is the whole Transfer task. Older HPSS keeps hpss_GetBatchAsynchStatus().
 */

/*
 * Fallback to a constant request ID for stage requests when a task ID is not
 * avilable so that we can query the stage request status between processes.
 */
#if HPSS_MAJOR_VERSION >= 8
static hpss_reqid_t DEFAULT_REQUEST_ID = {0xdeadbeef, 0xdead, 0xbeef, 0xde, 0xad, {0xbe, 0xef, 0xde, 0xad, 0xbe, 0xef}};
#else
static hpss_reqid_t DEFAULT_REQUEST_ID = 0xDEADBEEF;
#endif

static void
_generate_request_id(
    const char                  *  TaskID,
    bitfile_id_t                *  BitfileID,
    hpss_reqid_t                *  RequestID)
{
    // If we do not have a Task ID, log a warning and return the default.
    if (!is_valid_uuid(TaskID))
    {
        WARN("No task ID available for stage request. Using the default request id.");
        memcpy(RequestID, &DEFAULT_REQUEST_ID, sizeof(*RequestID));
        return;
    }

    globus_result_t result = generate_callback_id(TaskID, BitfileID, RequestID);
    if (result != GLOBUS_SUCCESS)
    {
        WARN("Using the default request id.");
        memcpy(RequestID, &DEFAULT_REQUEST_ID, sizeof(*RequestID));
        return;
    }

    // This debug is here to allow us to verify the computation
    DEBUG("Using request ID %s for Task ID %s and %s %s",
        HPSS_REQID_T(*RequestID),
        TaskID,
#if (HPSS_MAJOR_VERSION == 7 && HPSS_MINOR_VERSION > 4) || HPSS_MAJOR_VERSION >= 8
        "bitfile ID",
        HPSSOID_T(BitfileID->BfId)
#else
        "bitfile's ObjectID",
        HPSS_UUID_T(BitfileID->ObjectID)
#endif
    );
}

static globus_result_t
check_request_status(hpss_reqid_t RequestID, bitfile_id_t *BitfileID, int *Status)
{
#if (HPSS_MAJOR_VERSION == 7 && HPSS_MINOR_VERSION > 4) || HPSS_MAJOR_VERSION >= 8
    int retval = Hpss_GetAsyncStatus(RequestID, BitfileID, Status);
#else
    int retval = Hpss_GetAsynchStatus(RequestID, BitfileID, Status);
#endif

    if (retval)
        return hpss_error_to_globus_result(retval);

    switch (*Status)
    {
    case HPSS_STAGE_STATUS_UNKNOWN:
        DEBUG("Stage request status UNKNOWN");
        break;
    case HPSS_STAGE_STATUS_ACTIVE:
        DEBUG("Stage request status ACTIVE");
        break;
    case HPSS_STAGE_STATUS_QUEUED:
        DEBUG("Stage request status QUEUED");
        break;
    }

    return GLOBUS_SUCCESS;
}

int
min(size_t x, size_t y)
{
    if (x < y)
        return x;
    return y;
}

static globus_result_t
_build_callback_addr(
    hpss_reqid_t                   CallbackID,
    bfs_callback_addr_t         *  CallbackAddr) // OUT
{
    memset(CallbackAddr, 0, sizeof(*CallbackAddr));

    const char *callback_addr_str = getenv("ASYNC_CALLBACK_ADDR");
#if (HPSS_MAJOR_VERSION == 11 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 11
    // The stage calls use BFS_NO_CB, so HPSS never calls back and no
    // callback address is needed. Tell admins once per session that the
    // setting can go.
    static int logged_ignored = 0;
    if (callback_addr_str && !logged_ignored)
    {
        INFO("$ASYNC_CALLBACK_ADDR is set but is no longer needed with HPSS "
             "11.3 and newer, and is ignored. You can remove it and stop the "
             "listener at %s.", callback_addr_str);
        logged_ignored = 1;
    }
    callback_addr_str = NULL;
#endif
    if (callback_addr_str)
    {
        char node[NI_MAXHOST];
        char serv[NI_MAXSERV];

        memset(node, 0, sizeof(node));
        memset(serv, 0, sizeof(serv));

        char *colon;
        if ((colon = strchr(callback_addr_str, ':')))
        {
            strncpy(node,
                    callback_addr_str,
                    min(sizeof(node) - 1, colon - callback_addr_str));
            snprintf(serv, sizeof(serv), "%s", colon + 1);
        } else
        {
            strncpy(node, callback_addr_str, sizeof(node) - 1);
        }

        char errbuf[HPSS_NET_MAXBUF];
        int retval = Hpss_net_getaddrinfo(node,
                                          serv,
                                          0,
                                          HPSS_IPPROTO_TCP,
                                          &CallbackAddr->sockaddr,
                                          errbuf,
                                          sizeof(errbuf));

        if (retval)
        {
            ERROR("Failed to set stage callback address %s: %d (%s) - %s",
                   callback_addr_str,
                   retval,
                   gai_strerror(hpss_error_status(retval)),
                   errbuf);
            return hpss_error_to_globus_result(retval);
        }
    }

    CallbackAddr->id = CallbackID;
    return GLOBUS_SUCCESS;
}


static globus_result_t
submit_stage_request(const char *Pathname, hpss_reqid_t RequestID)
{
    hpss_fileattr_t fattrs;
    int retval = Hpss_FileGetAttributes((char *)Pathname, &fattrs);
    if (retval)
        return hpss_error_to_globus_result(retval);

    bfs_callback_addr_t callback_addr;

    globus_result_t result = _build_callback_addr(RequestID, &callback_addr);
    if (result)
        return result;

    DEBUG("Requesting stage for %s", Pathname);

    /*
     * We use hpss_StageCallBack() so that we do not block while the
     * stage completes. We could use hpss_Open(O_NONBLOCK) and then
     * hpss_Stage(BFS_ASYNCH_CALL) but then we block in hpss_Close().
     */
    bitfile_id_t bitfile_id;
    retval = Hpss_StageCallBack((char *)Pathname,
                                cast64m(0),
                                fattrs.Attrs.DataLength,
                                0,
                                &callback_addr,
#if (HPSS_MAJOR_VERSION == 11 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 11
                                BFS_STAGE_ALL | BFS_NO_CB,
#else
                                BFS_STAGE_ALL,
#endif
                                &RequestID,
                                &bitfile_id);
    if (retval)
        return hpss_error_to_globus_result(retval);

    return GLOBUS_SUCCESS;
}

static residency_t
check_xattr_residency(hpss_xfileattr_t *XFileAttr)
{
    /* Check if this is a regular file. */
    if (XFileAttr->Attrs.Type != NS_OBJECT_TYPE_FILE &&
        XFileAttr->Attrs.Type != NS_OBJECT_TYPE_HARD_LINK)
    {
        return RESIDENCY_RESIDENT;
    }

    /* Check if the top level is tape. */
    if (XFileAttr->SCAttrib[0].Flags & BFS_BFATTRS_LEVEL_IS_TAPE)
    {
        return RESIDENCY_TAPE_ONLY;
    }

    /* Handle zero length files. */
    if (eqz64m(XFileAttr->Attrs.DataLength))
    {
        return RESIDENCY_RESIDENT;
    }

    /*
     * Determine the archive status. Due to holes, we can not expect
     * XFileAttr->Attrs.DataLength bytes on disk. And we really don't know
     * how much data is really in this file. So the algorithm assumes the
     * file is staged unless it finds a tape SC that has more BytesAtLevel
     * than the disk SCs before it.
     */
    int      level     = 0;
    uint64_t max_bytes = 0;

    for (level = 0; level < HPSS_MAX_STORAGE_LEVELS; level++)
    {
        if (XFileAttr->SCAttrib[level].Flags & BFS_BFATTRS_LEVEL_IS_DISK)
        {
            /* Save the largest count of bytes on disk. */
            if (gt64(XFileAttr->SCAttrib[level].BytesAtLevel, max_bytes))
                max_bytes = XFileAttr->SCAttrib[level].BytesAtLevel;
        } else if (XFileAttr->SCAttrib[level].Flags & BFS_BFATTRS_LEVEL_IS_TAPE)
        {
            /* File is purged if more bytes are on tape. */
            if (gt64(XFileAttr->SCAttrib[level].BytesAtLevel, max_bytes))
                return RESIDENCY_ARCHIVED;
        }
    }

    return RESIDENCY_RESIDENT;
}

static globus_result_t
check_file_residency(const char *Pathname, residency_t *Residency)
{
    int              retval = 0;
    hpss_xfileattr_t xattr;

    memset(&xattr, 0, sizeof(hpss_xfileattr_t));

    /*
     * Stat the object. Without API_GET_XATTRS_NO_BLOCK, this call would hang
     * on any file moving between levels in its hierarchy (ie staging).
     */
    retval = Hpss_FileGetXAttributes((char *)Pathname,
                                     API_GET_STATS_FOR_ALL_LEVELS |
                                         API_GET_XATTRS_NO_BLOCK,
                                     0,
                                     &xattr);

    if (retval)
        return hpss_error_to_globus_result(retval);

    *Residency = check_xattr_residency(&xattr);

    /* Release the hpss_xfileattr_t */
    free_xfileattr(&xattr);

    switch (*Residency)
    {
    case RESIDENCY_ARCHIVED:
        DEBUG("File is ARCHIVED: %s", Pathname);
        break;
    case RESIDENCY_RESIDENT:
        DEBUG("File is RESIDENT: %s", Pathname);
        break;
    case RESIDENCY_TAPE_ONLY:
        DEBUG("File is TAPE_ONLY: %s", Pathname);
        break;
    }

    return GLOBUS_SUCCESS;
}

static globus_result_t
stage_get_timeout(globus_gfs_operation_t     Operation,
                  globus_gfs_command_info_t *CommandInfo,
                  int *                      Timeout)
{
    globus_result_t result;
    char **         argv   = NULL;
    int             argc   = 0;
    int             retval = 0;

    /* Get the command arguments. */
    result = globus_gridftp_server_query_op_info(Operation,
                                                 CommandInfo->op_info,
                                                 GLOBUS_GFS_OP_INFO_CMD_ARGS,
                                                 &argv,
                                                 &argc);

    if (result)
        return GlobusGFSErrorWrapFailed("Unable to get command args", result);

    /* Convert the timeout. */
    retval = sscanf(argv[2], "%d", Timeout);
    if (retval != 1)
        return GlobusGFSErrorGeneric("Illegal timeout value");

    return GLOBUS_SUCCESS;
}

static globus_result_t
get_bitfile_id(const char *Pathname, bitfile_id_t *bitfile_id)
{
    hpss_fileattr_t attrs;
    int retval = Hpss_FileGetAttributes((char *)Pathname, &attrs);
    if (retval)
        return hpss_error_to_globus_result(retval);

    memcpy(bitfile_id, &ATTR_TO_BFID(attrs), sizeof(bitfile_id_t));
    return GLOBUS_SUCCESS;
}

static char *
generate_output(const char *Pathname, residency_t Residency)
{
    if (Residency == RESIDENCY_RESIDENT)
        return globus_common_create_string(
            "250 Stage of file %s succeeded.\r\n", Pathname);

    if (Residency == RESIDENCY_TAPE_ONLY)
        return globus_common_create_string(
            "250 %s is on a tape only class of service.\r\n", Pathname);

    return globus_common_create_string(
        "450 %s: is being retrieved from the archive...\r\n", Pathname);
}

/* Returns 1 if Timeout has elapsed, 0 otherwise. */
static int
pause_1_second(time_t StartTime, int Timeout)
{
    if ((time(NULL) - StartTime) > Timeout)
        return 1;

    // Sleep for 1.0 seconds
    struct timeval tv;
    tv.tv_sec  = 1;
    tv.tv_usec = 0;
    select(0, NULL, NULL, NULL, &tv);

    return 0;
}

/*
 * Improved staging logging.
 *
 * If INFO log mode is enabled, log:
 * - FTP command issued by the client (ie. STAGE or STGFILE)
 * - Path
 * - Tape ID
 * - Tape Section
 * - Tape Section Offset
 *
 * Take into account exceptions:
 * - Files on a disk-only COS
 * - Files on disk that are not yet on tape
 */
static void
_log_stage_order(const char * Command,
                 const char * Pathname)
{
    int retval = 0;
    int level = 0;
    hpss_xfileattr_t xattr;

    // Skip the lookup overhead unless GLOBUS_GRIDFTP_SERVER_HPSS_DEBUG
    // includes INFO
    if (!GlobusDebugTrue(GLOBUS_GRIDFTP_SERVER_HPSS, LOG_TYPE_INFO))
        return;

    // Stat the object
    memset(&xattr, 0, sizeof(hpss_xfileattr_t));
    retval = Hpss_FileGetXAttributes((char *)Pathname,
                                     API_GET_STATS_FOR_ALL_LEVELS | API_GET_XATTRS_NO_BLOCK,
                                     0,
                                     &xattr);

    if (retval)
    {
        WARN("Could not look up the tape position of %s (%s). %s",
             Pathname,
             Command,
             hpss_ErrnoString(hpss_error_get(retval).returned_value));
        return;
    }

    for (level = 0; level < HPSS_MAX_STORAGE_LEVELS; level++)
    {
        // Break on the first tape storage class
        if (xattr.SCAttrib[level].Flags & BFS_BFATTRS_LEVEL_IS_TAPE)
            break;
    }

    // No tape storage classes
    if (level == HPSS_MAX_STORAGE_LEVELS)
    {
        INFO("Tape position of %s (%s): disk-only COS", Pathname, Command);
        goto cleanup;
    }

    // The file's COS has a tape level but first VV on the COS has not yet
    // been assigned PVs. This file is on disk and not yet purged so no need
    // to report tape attributes.
    if (xattr.SCAttrib[level].VVAttrib[0].PVList == NULL)
    {
        INFO("Tape position of %s (%s): not yet assigned a tape volume",
             Pathname,
             Command);
        goto cleanup;
    }

    INFO("Tape position of %s (%s): TapeID=%s TapeSection=%"PRId32
         " TapeSectionOffset=%"PRIu64,
        Pathname,
        Command,
        xattr.SCAttrib[level].VVAttrib[0].PVList->List.List_val[0].Name,
        xattr.SCAttrib[level].VVAttrib[0].RelPosition,
        xattr.SCAttrib[level].VVAttrib[0].RelPositionOffset);

cleanup:
    /* Release the hpss_xfileattr_t */
    free_xfileattr(&xattr);
}

// DSI entry point
void
stage(globus_gfs_operation_t     Operation,
      globus_gfs_command_info_t *CommandInfo,
      commands_callback          Callback)
{
    char *          command_output = NULL;
    char *          task_id        = NULL;
    residency_t     residency      = RESIDENCY_ARCHIVED;
    int             timeout;
    bitfile_id_t    bitfile_id;
    hpss_reqid_t    request_id;
    globus_result_t result;

    // Log the path and its tape facts
    _log_stage_order("STAGE", CommandInfo->pathname);

    result = stage_get_timeout(Operation, CommandInfo, &timeout);
    if (result)
        goto cleanup;

    globus_gridftp_server_get_task_id(Operation, &task_id);

    result = get_bitfile_id(CommandInfo->pathname, &bitfile_id);
    if (result)
        goto cleanup;

    time_t start_time      = time(NULL);
    int    time_elapsed    = 0;
    int    have_request_id = 0;
    while (residency == RESIDENCY_ARCHIVED && !time_elapsed)
    {
        result = check_file_residency(CommandInfo->pathname, &residency);
        if (result)
            goto cleanup;
        if (residency != RESIDENCY_ARCHIVED)
            break;

        // The request ID only depends on the task and the file, so build it
        // once; _generate_request_id() warns each time it has no task ID.
        if (!have_request_id)
        {
            _generate_request_id(task_id, &bitfile_id, &request_id);
            have_request_id = 1;
        }

        int status;
        result = check_request_status(request_id, &bitfile_id, &status);
        if (result)
            goto cleanup;

        if (status == HPSS_STAGE_STATUS_UNKNOWN)
        {
            result = submit_stage_request(CommandInfo->pathname, request_id);
            if (result)
                goto cleanup;
        }

        time_elapsed = pause_1_second(start_time, timeout);
    }

    command_output = generate_output(CommandInfo->pathname, residency);

cleanup:
    Callback(Operation, result, command_output);
    if (command_output)
        globus_free(command_output);
    if (task_id)
        free(task_id);
}

#if (HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9
//
// New stage interface
//

/*
 * Batch stage structure. Keeps state between successive staging calls.
 */
struct batch_stage {
    bfs_bitfile_obj_handle_t bfobjs[BATCH_STAGE_MAX_FILES];
    int count;
};

// BatchStage should be pointer-to-NULL on first call
void
stgbegin(
    globus_gfs_operation_t         Operation,    // IN
    globus_gfs_command_info_t   *  CommandInfo,  // IN
    batch_stage_t               ** BatchStage,   // IN/OUT
    commands_callback              Callback)     // IN
{
    if (*BatchStage != NULL)
    {
        Callback(
            Operation,
            GLOBUS_SUCCESS,
            "503 Command out of sequence. A staging session is already active.\r\n");
        return;
    }

    *BatchStage = calloc(1, sizeof(**BatchStage));
    if (*BatchStage == NULL)
    {
        Callback(Operation, GlobusGFSErrorMemory("batch_stage_t"), NULL);
        return;
    }

    Callback(
        Operation,
        GLOBUS_SUCCESS,
        "350 SITE STGBEGIN successful. Follow with SITE STGFILE.\r\n");
}

static globus_result_t
_generate_callback_id(
    globus_gfs_operation_t         Operation,  // IN
    hpss_reqid_t                *  CallbackID) // OUT
{
    char * task_id = NULL;

    globus_gridftp_server_get_task_id(Operation, &task_id);
    if (!is_valid_uuid(task_id))
    {
        ERROR("No valid task ID available for stage request.");
        free(task_id);
        return GlobusGFSErrorGeneric("No valid task ID available for stage request.");
    }

    globus_result_t result = generate_callback_id(task_id, NULL, CallbackID);
    free(task_id);
    return result;
}

static globus_result_t
_submit_batch_stage(
    globus_gfs_operation_t         Operation, // IN
    bfs_bitfile_obj_handle_t    *  BfObjs,    // IN
    int                            Count,     // IN
    hpss_reqid_t                *  RequestID) // OUT
{
    int                            retval = 0;
    hpss_reqid_t                   callback_id;
    hpss_stage_batch_t             stage_batch;
    globus_result_t                result;
    bfs_callback_addr_t            callback_addr;
    hpss_stage_bitfile_list_t      bfids;
    hpss_stage_batch_status_t      status;

    retval = HpssAPI_StageBatchInit(&stage_batch, Count);
    if (retval)
        return hpss_error_to_globus_result(retval);

    for (int i = 0; i < Count; i++)
    {
        retval = HpssAPI_StageBatchInsertBFObj(&stage_batch,
                                               i,
                                               &BfObjs[i],
                                               0, // FromStorageLevel
                                               0, // ToStorageLevel
                                               0, // Offset
                                               0, // Length
#if (HPSS_MAJOR_VERSION == 11 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 11
                                               BFS_STAGE_ALL | BFS_NO_CB);
#else
                                               BFS_STAGE_ALL);
#endif
        if (retval)
        {
            HpssAPI_StageBatchFree(&stage_batch);
            return hpss_error_to_globus_result(retval);
        }
    }

    /*
     * Calculate the callback ID.
     */
    result = _generate_callback_id(Operation, &callback_id);
    if (result != GLOBUS_SUCCESS)
    {
        HpssAPI_StageBatchFree(&stage_batch);
        return result;
    }

    /*
     * Build the callback addr.
     */
    result = _build_callback_addr(callback_id, &callback_addr);
    if (result)
    {
        HpssAPI_StageBatchFree(&stage_batch);
        return result;
    }

    /*
     * hpss_StageBatchCallBack() doesn't just fill in BFObjsList and Status:
     * it updates them in place and follows any pointers already in them.
     * Left uninitialized they hold stack garbage, and HPSS 11.3 segfaulted
     * in API_UpdateBatchStatus() writing through it. The HPSS manual lists
     * both as plain outputs. Zeroing them is required, not optional.
     */
    memset(&bfids, 0, sizeof(bfids));
    memset(&status, 0, sizeof(status));

    /*
     * Submit the batch stage request.
     */
    // Batch->List.List_len must equal the number of files to stage (no unsed
    // indices in the array) or hpss_StageBatchCallBack() will return -95.
    retval = Hpss_StageBatchCallBack(&stage_batch,   // IN
                                     &callback_addr, // IN
                                     RequestID,      // OUT
                                     &bfids,         // OUT
                                     &status);       // OUT

    if (retval)
    {
        HpssAPI_StageBatchFree(&stage_batch);
        return hpss_error_to_globus_result(retval);
    }

    HpssAPI_StageBatchFree(&stage_batch);
    if (bfids.BFList.BFList_val)
        free(bfids.BFList.BFList_val);
    // The per-file StageStatus in Status isn't checked. A file that was
    // queued for staging reports HPSS_ENOTALLMOVED (-1406) on HPSS 9.3 and
    // HPSS_EQUEUED (-8006) on HPSS 11.3.
    HpssAPI_StageStatusFree(&status);
    return GLOBUS_SUCCESS;
}

void
stgfile(
    globus_gfs_operation_t         Operation,   // IN
    globus_gfs_command_info_t   *  CommandInfo, // IN
    batch_stage_t               *  BatchStage,  // IN/OUT
    commands_callback              Callback)    // IN
{
    // Log the path and its tape facts
    _log_stage_order("STGFILE", CommandInfo->pathname);

    if (BatchStage == NULL)
    {
        Callback(
            Operation,
            GLOBUS_SUCCESS,
            "503 Command out of sequence. Call SITE STGBEGIN first.\r\n");
        return;
    }

    hpss_fileattr_t fattrs;
    int retval = Hpss_FileGetAttributes((char *)CommandInfo->pathname, &fattrs);
    if (retval)
    {
        Callback(
            Operation,
            hpss_error_to_globus_result(retval),
            NULL);
        return;
    }

    if (fattrs.Attrs.Type != NS_OBJECT_TYPE_FILE &&
        fattrs.Attrs.Type != NS_OBJECT_TYPE_HARD_LINK)
    {
        Callback(
            Operation,
            GLOBUS_SUCCESS,
            "550 Path does not refer to a regular file or hard link.\r\n");
        return;
    }

    memcpy(&BatchStage->bfobjs[BatchStage->count++],
           &fattrs.Attrs.BitfileObj,
           sizeof(fattrs.Attrs.BitfileObj));

    if (BatchStage->count < BATCH_STAGE_MAX_FILES)
    {
        Callback(
            Operation,
            GLOBUS_SUCCESS,
            "200 File queued. Stage is pending and ready to submit.\r\n");
        return;
    }

    hpss_reqid_t request_id;
    globus_result_t result = _submit_batch_stage(Operation,
                                                 BatchStage->bfobjs,
                                                 BatchStage->count,
                                                 &request_id);

    if (result)
    {
        // The batch was not submitted. Drop this file so the reply ("not
        // queued") is accurate and the caller can simply retry it; the
        // earlier files stay queued. See "Retrying STGFILE and STGEND" below.
        BatchStage->count--;
        Callback(Operation, result, NULL);
        return;
    }

    /*
     * Retrying STGFILE and STGEND.
     *
     * HPSS has accepted the batch, but this command can still fail below
     * (request ID conversion or reply allocation). The client then gets an
     * error and never learns this batch's request ID. Retrying is safe, and
     * so is reconnecting and starting the stage request over:
     *
     * - STGFILE: the files just submitted are no longer queued, so a retry
     *   queues this file again as the first file of a new batch. The client
     *   may assume the next request ID it gets also covers the files in
     *   this batch. STGCHK with that ID will not know them, and the client
     *   re-issues stage requests for them.
     * - STGEND: the batch is kept until the reply is built, so a retry
     *   submits the same files again and returns the new request ID.
     *
     * Either way some files are submitted twice, which does no harm.
     * Globus Transfer does not currently retry these commands.
     */
    BatchStage->count = 0;

    char * request_id_str = NULL;
    result = hpss_reqid_to_string(&request_id, &request_id_str);
    if (result)
    {
        Callback(Operation, result, NULL);
        return;
    }

    size_t cnt = snprintf(NULL,
                          0,
                          "250 Batch submitted to tape system. Request ID: %s.\r\n",
                          request_id_str);
    char * response = calloc(cnt+1, 1);
    if (response == NULL)
    {
        free(request_id_str);
        Callback(Operation, GlobusGFSErrorMemory("response"), NULL);
        return;
    }
    snprintf(response,
             cnt+1,
             "250 Batch submitted to tape system. Request ID: %s.\r\n",
             request_id_str);

    Callback(Operation, GLOBUS_SUCCESS, response);
    free(request_id_str);
    free(response);
    return;
}

void
stgend(
    globus_gfs_operation_t         Operation,    // IN
    globus_gfs_command_info_t   *  CommandInfo,  // IN
    batch_stage_t               ** BatchStage,   // IN/OUT
    commands_callback              Callback)     // IN
{
    if (*BatchStage == NULL)
    {
        Callback(
            Operation,
            GLOBUS_SUCCESS,
            "503 Command out of sequence. No active staging session to end.\r\n");
        return;
    }

    if ((*BatchStage)->count == 0)
    {
        free(*BatchStage);
        *BatchStage = NULL;

        Callback(
            Operation,
            GLOBUS_SUCCESS,
            "200 No pending files to submit to tape system. Stage session ended.\r\n");
        return;
    }

    hpss_reqid_t request_id;
    globus_result_t result = _submit_batch_stage(Operation,
                                                 (*BatchStage)->bfobjs,
                                                 (*BatchStage)->count,
                                                 &request_id);

    if (result)
    {
        Callback(Operation, result, NULL);
        return;
    }

    // On a failure past this point, see "Retrying STGFILE and STGEND" in
    // stgfile().
    char * request_id_str = NULL;
    result = hpss_reqid_to_string(&request_id, &request_id_str);
    if (result)
    {
        Callback(Operation, result, NULL);
        return;
    }
    size_t cnt = snprintf(NULL,
                          0,
                          "250 Remaining files submitted to tape system. Request ID: %s.\r\n",
                          request_id_str);
    char * response = calloc(cnt+1, 1);
    if (response == NULL)
    {
        free(request_id_str);
        Callback(Operation, GlobusGFSErrorMemory("response"), NULL);
        return;
    }
    snprintf(response,
             cnt+1,
             "250 Remaining files submitted to tape system. Request ID: %s.\r\n",
             request_id_str);

    free(*BatchStage);
    *BatchStage = NULL;

    Callback(Operation, GLOBUS_SUCCESS, response);
    free(request_id_str);
    free(response);
}

static globus_result_t
_get_request_id_arg(
    globus_gfs_operation_t         Operation,
    globus_gfs_command_info_t   *  CommandInfo,
    hpss_reqid_t                *  RequestID)
{
    globus_result_t result;
    char **         argv   = NULL;
    int             argc   = 0;

    /* Get the command arguments. */
    result = globus_gridftp_server_query_op_info(Operation,
                                                 CommandInfo->op_info,
                                                 GLOBUS_GFS_OP_INFO_CMD_ARGS,
                                                 &argv,
                                                 &argc);

    if (result)
        return GlobusGFSErrorWrapFailed("Unable to get command args", result);

    if (!is_valid_uuid(argv[2]))
    {
        ERROR("Invalid request_id value for STGCHK.");
        return GlobusGFSErrorGeneric("Invalid request_id value for STGCHK");
    }

    return string_to_hpss_reqid(argv[2], RequestID);
}

void
stgchk(
    globus_gfs_operation_t         Operation,    // IN
    globus_gfs_command_info_t   *  CommandInfo,  // IN
    commands_callback              Callback)     // IN
{
    hpss_reqid_t                   callback_id;
    residency_t                    residency;
    globus_result_t                result;
    int                            request_exists = 0;

    result = check_file_residency(CommandInfo->pathname, &residency);
    if (result)
    {
        Callback(Operation, result, NULL);
        return;
    }

    if (residency == RESIDENCY_RESIDENT)
    {
        Callback(Operation, GLOBUS_SUCCESS, "211 File is resident on disk\r\n");
        return;
    }

    /*
     * Otherwise, check the status of the stage request
     */

    /*
     * The caller should have included the request ID (aka callback ID).
     */
    result = _get_request_id_arg(Operation, CommandInfo, &callback_id);
    if (result != GLOBUS_SUCCESS)
    {
        Callback(Operation, result, NULL);
        return;
    }

    hpss_fileattr_t fattrs;
    int retval = Hpss_FileGetAttributes((char *)CommandInfo->pathname, &fattrs);
    if (retval)
    {
        Callback(Operation, hpss_error_to_globus_result(retval), NULL);
        return;
    }

#if (HPSS_MAJOR_VERSION == 11 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 11
    /*
     * Batch stage requests are submitted with BFS_NO_CB, and the HPSS 11.3
     * manual names hpss_GetAsyncStatus() for checking those. It reports one
     * file's request under the callback ID: QUEUED or ACTIVE while the
     * request exists, UNKNOWN once it is gone.
     */
    int32_t stage_status = HPSS_STAGE_STATUS_UNKNOWN;
    retval = Hpss_GetAsyncStatus(callback_id,
                                 &fattrs.Attrs.BitfileObj,
                                 &stage_status);
    if (retval)
    {
        Callback(Operation, hpss_error_to_globus_result(retval), NULL);
        return;
    }
    request_exists = (stage_status != HPSS_STAGE_STATUS_UNKNOWN);
#else
    hpss_stage_batch_status_t      stage_batch_status;
    hpss_stage_bitfile_list_t      bfids;

    bfids.BFList.BFList_len = 1;
    bfids.BFList.BFList_val = &fattrs.Attrs.BitfileObj;

    // Zero the status first, as for hpss_StageBatchCallBack() in
    // _submit_batch_stage(): HPSS may update it in place rather than fill
    // it in. Required, not optional.
    memset(&stage_batch_status, 0, sizeof(stage_batch_status));

    retval = Hpss_GetBatchAsynchStatus(callback_id,              // IN
                                       &bfids,                   // IN
                                       HPSS_STAGE_STATUS_BFS_SS, // IN
                                       &stage_batch_status);     // OUT
    if (retval)
    {
        Callback(Operation, hpss_error_to_globus_result(retval), NULL);
        return;
    }

    // Stage does not exist: StageStatus=0, RequestId=00000000-0000-0000-0000-000000000000, Position=-1
    // Stage in progress: StageStatus=2, RequestId=8f23a1c6-9ee7-184c-8f78-6edfb1235f3c, Position=-2147483648
    //     RequestID value changes on each request to get status
    request_exists = (stage_batch_status.StatusList.StatusList_val[0].StageStatus != 0);
    HpssAPI_StageStatusFree(&stage_batch_status);
#endif

    if (!request_exists)
    {
        Callback(Operation,
                 GLOBUS_SUCCESS,
                 "550 File is not on disk and tape mount does not exist. "
                 "Reissue 'SITE STGFILE' sequence for all non-transferred "
                 "files on this same request id.\r\n");
    } else
    {
        Callback(Operation,
                 GLOBUS_SUCCESS,
                 "213 File is not on disk but tape mount request still exists\r\n");
    }
}

#endif  //(HPSS_MAJOR_VERSION == 9 && HPSS_MINOR_VERSION >= 3) || HPSS_MAJOR_VERSION > 9
