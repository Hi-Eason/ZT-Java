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

package com.starrocks.analysis;

import com.starrocks.sql.ast.AstVisitor;
import com.starrocks.sql.parser.NodePosition;

import java.util.Map;

/**
 * DirectExecuteHint 用于将 SQL 直接传递给 JDBC 数据源执行
 * lihx
 * 语法: /*+ direct_execute(enabled=true) *&#47;
 * 示例: 
 *   /*+ direct_execute(enabled=true) *&#47; INSERT INTO table VALUES (1, 2, 3);
 *   /*+ direct_execute(enabled=true) *&#47; CREATE TABLE test (id int);
 */
public class DirectExecuteHint extends HintNode {

    public static final String DIRECT_EXECUTE = "direct_execute";
    public static final int LEAST_LEN = 14; // "direct_execute".length()
    public static final String ENABLED_KEY = "enabled";

    private Map<String, String> value;

    public DirectExecuteHint(NodePosition pos, Map<String, String> value, String hintStr) {
        super(pos, hintStr);
        this.value = value;
    }

    @Override
    public Map<String, String> getValue() {
        return value;
    }

    /**
     * 检查 direct_execute 是否启用
     */
    public boolean isEnabled() {
        if (value == null || !value.containsKey(ENABLED_KEY)) {
            return false;
        }
        String enabled = value.get(ENABLED_KEY);
        return "true".equalsIgnoreCase(enabled) || "1".equals(enabled);
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return visitor.visitDirectExecuteHint(this, context);
    }
}

