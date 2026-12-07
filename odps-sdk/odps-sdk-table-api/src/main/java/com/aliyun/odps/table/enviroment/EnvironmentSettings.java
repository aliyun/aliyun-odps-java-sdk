/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.aliyun.odps.table.enviroment;

import java.util.List;
import java.util.Optional;

import com.aliyun.odps.table.configuration.RestOptions;
import com.aliyun.odps.table.utils.Preconditions;
import com.aliyun.odps.tracing.RequestTrace;

/**
 * Environment settings for table read/write
 */
public class EnvironmentSettings {

    private final ExecutionMode executionMode;

    private final String quotaName;
    private final String sharingQuotaToken;
    private final List<String> tags;

    private final Credentials credentials;

    private final String defaultProject;

    private final String defaultSchema;

    private final String serviceEndpoint;

    private final String tunnelEndpoint;

    private final RestOptions restOptions;

    private final RequestTrace requestTrace;

    private final Long slotNum;

    private final String httpProxy;

    private final String httpsProxy;

    private final boolean disableNettyLocalResolver;

    // TODO: Environment Credentials

    private EnvironmentSettings(Builder builder) {
        this.executionMode = builder.executionMode;
        this.quotaName = builder.quotaName;
        this.sharingQuotaToken = builder.sharingQuotaToken;
        this.tags = builder.tags;
        this.credentials = builder.credentials;
        this.defaultProject = builder.defaultProject;
        this.defaultSchema = builder.defaultSchema;
        this.serviceEndpoint = builder.serviceEndPoint;
        this.tunnelEndpoint = builder.tunnelEndpoint;
        this.restOptions = builder.restOptions;
        this.requestTrace = builder.requestTrace;
        this.slotNum = builder.slotNum;
        this.httpProxy = builder.httpProxy;
        this.httpsProxy = builder.httpsProxy;
        this.disableNettyLocalResolver = builder.disableNettyLocalResolver;
    }

    public ExecutionMode getExecutionMode() {
        return executionMode;
    }

    public Credentials getCredentials() {
        return credentials;
    }

    public Optional<String> getQuotaName() {
        return Optional.ofNullable(quotaName);
    }

    public Optional<String> getSharingQuotaToken() {
        return Optional.ofNullable(sharingQuotaToken);
    }

    public Optional<List<String>> getTags() {
        return Optional.ofNullable(tags);
    }

    public Optional<String> getDefaultProject() {
        return Optional.ofNullable(defaultProject);
    }

    public Optional<String> getDefaultSchema() {
        return Optional.ofNullable(defaultSchema);
    }

    public Optional<String> getServiceEndpoint() {
        return Optional.ofNullable(serviceEndpoint);
    }

    public Optional<String> getTunnelEndpoint() {
        return Optional.ofNullable(tunnelEndpoint);
    }

    public Optional<RestOptions> getRestOptions() {
        return Optional.ofNullable(restOptions);
    }

    /** Internal request metadata shared by the V1 and V2 transports. */
    public RequestTrace getRequestTrace() {
        return requestTrace;
    }

    public Optional<Long> getSlotNum() {
        return Optional.ofNullable(slotNum);
    }

    public Optional<String> getHttpProxy() {
        return Optional.ofNullable(httpProxy);
    }

    public Optional<String> getHttpsProxy() {
        return Optional.ofNullable(httpsProxy);
    }

    public boolean isDisableNettyLocalResolver() {
        return disableNettyLocalResolver;
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    public enum ExecutionMode {
        REMOTE,
        LOCAL,
        AUTOMATIC
    }

    public static class Builder {
        private ExecutionMode executionMode = ExecutionMode.AUTOMATIC;
        private Credentials credentials;
        private String defaultProject;
        private String defaultSchema;
        private String quotaName;
        private String sharingQuotaToken;
        private List<String> tags;
        private String serviceEndPoint;
        private String tunnelEndpoint;
        private RestOptions restOptions;
        private RequestTrace requestTrace = RequestTrace.environment();
        private Long slotNum;
        private String httpProxy;
        private String httpsProxy;
        private boolean disableNettyLocalResolver;

        public Builder inLocalMode() {
            this.executionMode = ExecutionMode.LOCAL;
            return this;
        }

        public Builder inRemoteMode() {
            this.executionMode = ExecutionMode.REMOTE;
            return this;
        }

        public Builder inAutoMode() {
            this.executionMode = ExecutionMode.AUTOMATIC;
            return this;
        }

        public Builder withCredentials(Credentials credentials) {
            Preconditions.checkNotNull(credentials, "Credentials");
            this.credentials = credentials;
            return this;
        }

        public Builder withDefaultProject(String projectName) {
            Preconditions.checkString(projectName, "Project");
            this.defaultProject = projectName;
            return this;
        }

        public Builder withDefaultSchema(String schema) {
            Preconditions.checkString(schema, "Schema");
            this.defaultSchema = schema;
            return this;
        }

        public Builder withServiceEndpoint(String endPoint) {
            Preconditions.checkString(endPoint, "End point");
            this.serviceEndPoint = endPoint;
            return this;
        }

        public Builder withTunnelEndpoint(String endPoint) {
            Preconditions.checkString(endPoint, "Tunnel end point");
            this.tunnelEndpoint = endPoint;
            return this;
        }

        public Builder withQuotaName(String quotaName) {
            this.quotaName = quotaName;
            return this;
        }
        public Builder withSharingQuotaToken(String sharingQuotaToken) {
            this.sharingQuotaToken = sharingQuotaToken;
            return this;
        }

        public Builder withTags(List<String> tags) {
            this.tags = tags;
            return this;
        }

        public Builder withRestOptions(RestOptions restOptions) {
            Preconditions.checkNotNull(restOptions, "Rest Options");
            this.restOptions = restOptions;
            return this;
        }

        /** Replaces the environment UA suffix; null or empty clears it. */
        public Builder withUserAgentSuffix(String suffix) {
            this.requestTrace = requestTrace.withSuffix(suffix);
            return this;
        }

        public Builder withCallContextJson(String json) {
            this.requestTrace = requestTrace.withCallContextJson(json);
            return this;
        }

        /** Replaces both trace headers; null or empty values omit the corresponding header. */
        public Builder withTraceContext(String traceparent, String tracestate) {
            this.requestTrace = requestTrace.withTrace(traceparent, tracestate);
            return this;
        }

        /** Replaces traceparent and clears tracestate. */
        public Builder withTraceContext(String traceparent) {
            return withTraceContext(traceparent, null);
        }

        public Builder withSlotNum(Long slotNum) {
            Preconditions.checkLong(slotNum, 1, "Slot num");
            this.slotNum = slotNum;
            return this;
        }

        public Builder withHttpProxy(String httpProxy) {
            this.httpProxy = httpProxy;
            return this;
        }

        public Builder withHttpsProxy(String httpsProxy) {
            this.httpsProxy = httpsProxy;
            return this;
        }

        public Builder withDisableNettyLocalResolver(boolean disableNettyLocalResolver) {
            this.disableNettyLocalResolver = disableNettyLocalResolver;
            return this;
        }

        public EnvironmentSettings build() {
            Preconditions.checkNotNull(credentials,
                    "Credentials", "required");
            return new EnvironmentSettings(this);
        }
    }
}
