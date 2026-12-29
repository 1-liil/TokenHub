package com.tokenhub.mq;

/**
 * Failure that retrying cannot fix.
 *
 * <p>The distinction matters because the two paths end in different places:
 *
 * <ul>
 *   <li><b>Unrecoverable</b> - the order was never paid, was closed, does not exist,
 *       or the payload contradicts the order. Retrying produces the same verdict and
 *       just burns attempts, so the message goes straight to the dead letter queue.
 *       A human has to look at it.</li>
 *   <li><b>Recoverable</b> - deadlock, lock wait timeout, connection reset, broker
 *       or database briefly unavailable. The same input may well succeed in ten
 *       seconds, so the message goes to the delay queue and comes back.</li>
 * </ul>
 *
 * <p>Getting this backwards is not symmetric: treating a recoverable error as
 * unrecoverable turns a blip into a manual intervention, while treating an
 * unrecoverable one as recoverable wastes a bounded number of attempts and then
 * dead letters anyway. So the default for the {@code catch (Exception)} branch is
 * "recoverable", and this exception is thrown only where the condition is provably
 * terminal.
 */
public class UnrecoverableEventException extends RuntimeException {

    private final String code;

    public UnrecoverableEventException(String code, String message) {
        super(code + ": " + message);
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
