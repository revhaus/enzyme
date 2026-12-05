/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * The input cannot be represented in the compact format (a limit was exceeded or the perfect hash did not
 * build). Not an error: the caller builds the stock relation instead and counts the reason.
 */
public final class BuildFallbackException extends Exception {
  private static final long serialVersionUID = 1L;
  private final String reason;

  public BuildFallbackException(String reason, String message) {
    super(message, null, false, false);
    this.reason = reason;
  }

  /** Short stable identifier of the cause, used as a counter name. */
  public String reason() {
    return reason;
  }
}
