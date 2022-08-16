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

import org.apache.flink.fs.coshadoop.shaded.com.qcloud.cos.auth.COSCredentials;
import org.apache.flink.fs.coshadoop.shaded.com.qcloud.cos.auth.COSCredentialsProvider;
import org.apache.flink.fs.coshadoop.shaded.com.qcloud.cos.auth.CredentialsEndpointProvider;
import org.apache.flink.fs.coshadoop.shaded.com.qcloud.cos.auth.InstanceCredentialsFetcher;
import org.apache.flink.fs.coshadoop.shaded.com.qcloud.cos.auth.InstanceCredentialsProvider;
import org.apache.flink.fs.coshadoop.shaded.com.qcloud.cos.auth.InstanceProfileCredentials;
import org.apache.flink.fs.coshadoop.shaded.com.qcloud.cos.exception.CosClientException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CosNConfigKeys;
import org.apache.hadoop.fs.auth.AbstractCOSCredentialProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.net.URI;

/**
 * An implementation of {@link COSCredentialsProvider} which allows to retrieve credentials via user
 * app id.
 */
public class OceanusCOSCredentialsProvider extends AbstractCOSCredentialProvider
        implements COSCredentialsProvider {
    private static final Logger LOG = LoggerFactory.getLogger(OceanusCOSCredentialsProvider.class);

    private String appId;

    private final InstanceCredentialsProvider cosCredentialsProvider;

    public OceanusCOSCredentialsProvider(@Nullable URI uri, Configuration conf) {

        super(uri, conf);

        if (null != conf) {
            this.appId = conf.get(CosNConfigKeys.COSN_APPID_KEY);
        }

        CredentialsEndpointProvider endpointProvider =
                new OceanusMetadataCredentialsEndpointProvider();
        InstanceCredentialsFetcher instanceCredentialsFetcher =
                new InstanceCredentialsFetcher(endpointProvider);
        this.cosCredentialsProvider = new InstanceCredentialsProvider(instanceCredentialsFetcher);
    }

    @Override
    public COSCredentials getCredentials() {
        try {
            COSCredentials cosCredentials = this.cosCredentialsProvider.getCredentials();
            // Compatible appId
            if (null != this.appId) {
                if (cosCredentials instanceof InstanceProfileCredentials) {
                    return new InstanceProfileCredentials(
                            this.appId,
                            cosCredentials.getCOSAccessKeyId(),
                            cosCredentials.getCOSSecretKey(),
                            ((InstanceProfileCredentials) cosCredentials).getSessionToken(),
                            ((InstanceProfileCredentials) cosCredentials).getExpiredTime());
                }
            }
            return cosCredentials;
        } catch (CosClientException e) {
            LOG.error("Failed to obtain the credentials from CosCredentialProvider.", e);
        }

        return null;
    }

    @Override
    public void refresh() {
        this.cosCredentialsProvider.refresh();
    }
}
