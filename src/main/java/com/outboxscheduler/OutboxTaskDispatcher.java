package com.outboxscheduler;

@FunctionalInterface
public interface OutboxTaskDispatcher {
    void dispatch(OutboxTaskRecord task) throws Exception;
}
