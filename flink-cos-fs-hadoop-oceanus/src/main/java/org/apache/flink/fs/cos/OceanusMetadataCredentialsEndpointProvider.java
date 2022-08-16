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

import org.apache.flink.fs.coshadoop.shaded.com.qcloud.cos.auth.CredentialsEndpointProvider;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;

/** An implementation of {@link CredentialsEndpointProvider} which gets credentials from oceanus. */
public class OceanusMetadataCredentialsEndpointProvider extends CredentialsEndpointProvider {

    @Override
    public URI getCredentialsEndpoint() throws URISyntaxException, IOException {
        return new URI("http://credentials-provider-service.oceanus:7856/access_key");
    }
}
