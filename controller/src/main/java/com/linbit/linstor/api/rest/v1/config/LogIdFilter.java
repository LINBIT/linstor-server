package com.linbit.linstor.api.rest.v1.config;

import com.linbit.linstor.logging.ErrorReporter;

import jakarta.annotation.Priority;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.PreMatching;
import jakarta.ws.rs.ext.Provider;

import org.slf4j.MDC;

/**
 * Assigns a new log id to every REST request. Request filters run on the same (pooled) worker thread as the resource
 * method, so this overwrites whatever log id a previous request left on that thread.
 */
@Provider
@PreMatching
@Priority(1)
public class LogIdFilter implements ContainerRequestFilter
{
    @Override
    public void filter(ContainerRequestContext requestContext)
    {
        MDC.put(ErrorReporter.LOGID, ErrorReporter.getNewLogId());
    }
}
