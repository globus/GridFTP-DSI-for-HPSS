#ifndef HPSS_DSI_STAT_H
#define HPSS_DSI_STAT_H

/*
 * Globus includes
 */
#include <_globus_gridftp_server.h>

/*
 * Local includes
 */
#include "hpss.h"

globus_result_t
stat_object(char *Pathname, globus_gfs_stat_t *);

globus_result_t
stat_link(char *Pathname, globus_gfs_stat_t *);

typedef globus_result_t (*stat_dir_cb)(globus_gfs_stat_t * Array,
                                       uint32_t            ArrayLength,
                                       uint32_t            End,
                                       void              * CallbackArg);

globus_result_t
stat_directory(char      * Pathname,
               stat_dir_cb Callback,
               void      * CallbackArg);

/*
 * The tape facts of a file as "X.tape.id=...;X.tape.sec=...;X.tape.off=...;"
 * for globus_gfs_stat_ext_t.facts. *TapeFacts is NULL (and the
 * result success) for files that have no tape copy yet or live on a
 * disk-only COS. The caller frees *TapeFacts.
 */
globus_result_t
stat_tape_facts_path(const char * Pathname, char ** TapeFacts);

globus_result_t
stat_tape_facts_handle(const ns_ObjHandle_t *  ObjHandle,
                       const char           *  Path,
                       char                 ** TapeFacts);

void
stat_destroy(globus_gfs_stat_t *);

void
stat_destroy_array(globus_gfs_stat_t *, int Count);

#endif /* HPSS_DSI_STAT_H */
