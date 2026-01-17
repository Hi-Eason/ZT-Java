// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.


package com.starrocks.catalog;

import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.io.Text;
import com.starrocks.common.io.Writable;
import com.starrocks.common.proc.BaseProcResult;
import com.starrocks.persist.gson.GsonUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.DataInput;
import java.io.IOException;
import java.util.Map;

public class Catalog implements Writable {
    public static final String CATALOG_TYPE = "type";

    // old external table uuid format: external_catalog_name.db_name.table_name.creation_time
    // new external table uuid format: table_name
    // internal table uuid format: table_id
    public static String getCompatibleTableUUID(String uuid) {
        return uuid.contains(".") ? uuid.split("\\.")[2] : uuid;
    }

    // old database uuid format: external_catalog_name.db_name
    // new database uuid format: db_name
    // internal database uuid format: db_id
    public static String getCompatibleDbUUID(String uuid) {
              //return uuid.contains(".") ? uuid.split("\\.")[1] : uuid;
        //lihx: 修复外部catalog数据库名包含点号导致权限混乱的问题
        // 问题：fsp_40.fsp、fsp_sit.fsp、fsp_uat.fsp 都被错误解析为 "fsp"
        // 解决：只处理3段以上的旧格式，2段直接返回
        if (!uuid.contains(".")||uuid.startsWith("default_catalog.")) {
            return uuid;  // 内部catalog的纯数字ID
        }
        String[] parts = uuid.split("\\.");
        if (parts.length > 2) {
            // 3段以上：旧格式 catalog.db.name，去掉第一段
            return String.join(".", java.util.Arrays.copyOfRange(parts, 1, parts.length));
        }
        // 2段：新格式的数据库名（如 fsp_40.fsp），直接返回
        return uuid;
    }

    // Reserved fields for later support operations such as rename
    @SerializedName("id")
    protected long id;
    @SerializedName(value = "name")
    protected String name;
    @SerializedName(value = "comment")
    protected String comment;
    @SerializedName(value = "config")
    protected Map<String, String> config;

    public Catalog(long id, String name, Map<String, String> config, String comment) {
        this.id = id;
        this.name = name;
        this.config = config;
        this.comment = comment;
    }

    public long getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getType() {
        return config.get(CATALOG_TYPE);
    }

    public Map<String, String> getConfig() {
        return config;
    }

    public String getComment() {
        return comment;
    }

    public String getDisplayComment() {
        return CatalogUtils.addEscapeCharacter(comment);
    }

    public void getProcNodeData(BaseProcResult result) {
        result.addRow(Lists.newArrayList(this.getName(), StringUtils.capitalize(config.get(CATALOG_TYPE)), this.getComment()));
    }

    public static Catalog read(DataInput in) throws IOException {
        String json = Text.readString(in);
        return GsonUtils.GSON.fromJson(json, Catalog.class);
    }


}
