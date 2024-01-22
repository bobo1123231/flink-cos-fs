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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.fs.cos;

import com.qcloud.cos.auth.CredentialsEndpointProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;

/** An implementation of {@link CredentialsEndpointProvider} which gets credentials from oceanus. */
public class OceanusMetadataCredentialsEndpointProvider extends CredentialsEndpointProvider {
    private static final Logger LOG = LoggerFactory.getLogger(OceanusMetadataCredentialsEndpointProvider.class);

    @Override
    public URI getCredentialsEndpoint() throws URISyntaxException, IOException {
        String credentialNamespace = "oceanus";
        String credentialNamespaceFromEnv = System.getenv("CREDENTIAL_NAMESPACE");
        if (credentialNamespaceFromEnv != null && !credentialNamespaceFromEnv.isEmpty() ) {
            credentialNamespace = credentialNamespaceFromEnv;
        }
        String URL = String.format("http://credentials-provider-service.%s:7856/access_key", credentialNamespace);
        LOG.info("Credential Url: {}", URL);
        return new URI(URL);
    }
}
