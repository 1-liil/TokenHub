package com.tokenhub.utils;

public interface ILock {
    boolean tryLock(long timeoutSec);

    void unlock();
}
