#ifndef NS_RUNTIME_H
#define NS_RUNTIME_H

#include "ns_common.h"
#include "ns_config.h"
#include "ns_logger.h"
#include "ns_state.h"
#include "ns_persistence.h"

typedef struct NsRuntime NsRuntime;

int ns_runtime_start(NsRuntime **runtime_out, NsConfig *cfg, NsLogger *logger,
                     NsState *state, NsPersistCtx *persist);
void ns_runtime_stop(NsRuntime *runtime);

#endif /* NS_RUNTIME_H */
