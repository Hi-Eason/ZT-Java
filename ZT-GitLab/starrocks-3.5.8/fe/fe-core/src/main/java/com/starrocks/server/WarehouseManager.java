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

package com.starrocks.server;

import com.google.common.base.Preconditions;
import com.google.common.collect.Sets;
import com.staros.util.LockCloseable;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.io.Writable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.persist.DropWarehouseLog;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.metablock.SRMetaBlockEOFException;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.sql.ast.warehouse.AlterWarehouseStmt;
import com.starrocks.sql.ast.warehouse.CreateWarehouseStmt;
import com.starrocks.sql.ast.warehouse.DropWarehouseStmt;
import com.starrocks.sql.ast.warehouse.ResumeWarehouseStmt;
import com.starrocks.sql.ast.warehouse.SuspendWarehouseStmt;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.Warehouse;
import org.apache.commons.collections.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;//lihx
import java.io.FileInputStream;//lihx
import java.util.Properties;//lihx
import java.util.concurrent.ConcurrentHashMap;//lihx
import java.util.concurrent.atomic.AtomicLong;//lihx
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

public class WarehouseManager implements Writable {
    private static final Logger LOG = LogManager.getLogger(WarehouseManager.class);

    public static final String DEFAULT_WAREHOUSE_NAME = "default_warehouse";
    public static final long DEFAULT_WAREHOUSE_ID = 0L;

    protected final Map<Long, Warehouse> idToWh = new HashMap<>();
    protected final Map<String, Warehouse> nameToWh = new HashMap<>();

        //lihx
    private final Map<Long,String> allWarehouses =Map.of(
        1L, "wh01",
        2L, "wh02",
        3L, "wh03",
        4L, "wh04",
        5L, "wh05",
        6L, "wh06",
        7L, "wh07",
        8L, "wh08",
        9L, "wh09",
        10L, "wh10"
);

    protected final ReadWriteLock rwLock = new ReentrantReadWriteLock();
        // lihx: 用户与warehouse映射配置
    private static final Map<String, String> userWarehouseMap = new ConcurrentHashMap<>();
    private static final AtomicLong lastUpdateTime = new AtomicLong(0L);
    private static final long UPDATE_INTERVAL_MS = 30 * 60 * 1000L; // 30分钟
    private static final String CONFIG_FILE_NAME = "user_warehouse_map.conf";


    public WarehouseManager() {
    }

    public void initDefaultWarehouse() {
        // gen a default warehouse
        // Be sure to make this initialization idempotent, the upper level may invoke it multiple times without
        // knowing it is initialized or not.
        try (LockCloseable ignored = new LockCloseable(rwLock.writeLock())) {
            if (!nameToWh.containsKey(DEFAULT_WAREHOUSE_NAME)) {
                Warehouse wh = new DefaultWarehouse(DEFAULT_WAREHOUSE_ID, DEFAULT_WAREHOUSE_NAME);
                nameToWh.put(wh.getName(), wh);
                idToWh.put(wh.getId(), wh);
                                allWarehouses.keySet()//lihx add
            .forEach(id -> {
                Warehouse warehouse = new DefaultWarehouse(id, allWarehouses.get(id));
                nameToWh.put(warehouse.getName(), warehouse);
                idToWh.put(warehouse.getId(), warehouse);
            });
            }
        }
    }

    public List<Warehouse> getAllWarehouses() {
        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            return new ArrayList<>(nameToWh.values());
        }
    }

    public List<Long> getAllWarehouseIds() {
        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            return new ArrayList<>(idToWh.keySet());
        }
    }

    public Warehouse getWarehouse(String warehouseName) {
        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            Warehouse warehouse = nameToWh.get(warehouseName);
            if (warehouse == null) {
                throw ErrorReportException.report(ErrorCode.ERR_UNKNOWN_WAREHOUSE, String.format("name: %s", warehouseName));
            }
            return warehouse;
        }
    }

    public Warehouse getWarehouse(long warehouseId) {
        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            Warehouse warehouse = idToWh.get(warehouseId);
            if (warehouse == null) {
                throw ErrorReportException.report(ErrorCode.ERR_UNKNOWN_WAREHOUSE, String.format("id: %d", warehouseId));
            }
            return warehouse;
        }
    }

    public Warehouse getWarehouseAllowNull(String warehouseName) {
        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            return nameToWh.get(warehouseName);
        }
    }

    public Warehouse getWarehouseAllowNull(long warehouseId) {
        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            return idToWh.get(warehouseId);
        }
    }

        public String getWarehouseNameByUser(String user, String warehouseName) {
        // lihx: 检查是否需要更新配置
        long currentTime = System.currentTimeMillis();
        long lastUpdate = lastUpdateTime.get();
        
        if (currentTime - lastUpdate > UPDATE_INTERVAL_MS) {
            // 尝试更新（使用 CAS 避免并发重复加载）
            if (lastUpdateTime.compareAndSet(lastUpdate, currentTime)) {
                loadUserWarehouseMapping();
            } 
        }
        
        // 从 map 中获取用户对应的 warehouse
        // 如果 user 为 null（如内部上下文），跳过用户映射查询
        if (user != null && userWarehouseMap!=null && !userWarehouseMap.isEmpty()) {
            String mappedWarehouse = userWarehouseMap.get(user);
            if (mappedWarehouse != null && !mappedWarehouse.isEmpty()) {
                //LOG.info("getWarehouseNameByUser: user: {}, mapped warehouse: {} (from config)", user, mappedWarehouse);
                return mappedWarehouse;
            }
        }
        
        // 没有映射配置，返回原值
        // 如果 warehouseName 为 null，返回默认 warehouse 名称
        //LOG.info("getWarehouseNameByUser: user: {}, using original warehouse: {}", user, warehouseName);
        return warehouseName != null ? warehouseName : DEFAULT_WAREHOUSE_NAME;
    }
    
    /**
     * lihx: 加载用户与 warehouse 的映射配置
     * 从 config/user_warehouse_map.conf 读取 properties 格式：user=warehouse
     */
    private void loadUserWarehouseMapping() {
        try {
            // 获取 FE 的 config 目录路径
            String feHome = System.getenv("STARROCKS_HOME");
            if (feHome == null || feHome.isEmpty()) {
                feHome = System.getProperty("user.dir");
            }
            
            File configFile = new File(feHome, "conf" + File.separator + CONFIG_FILE_NAME);
            
            if (!configFile.exists()) {
                LOG.warn("User warehouse mapping config file not found: {}", configFile.getAbsolutePath());
                return;
            }
            
            Properties properties = new Properties();
            try (FileInputStream fis = new FileInputStream(configFile)) {
                properties.load(fis);
            }
            
            // 清空旧的映射
            
            // 加载新的映射
            for (String key : properties.stringPropertyNames()) {
                String value = properties.getProperty(key);
                if (value != null && !value.trim().isEmpty()) {
                    userWarehouseMap.put(key.trim(), value.trim());
                }
            }
            
            LOG.info("Successfully loaded user warehouse mapping from {}, total {} mappings", 
                    configFile.getAbsolutePath(), userWarehouseMap.size());
            
        } catch (IOException e) {
            LOG.error("Failed to load user warehouse mapping config", e);
        }
    }
    public boolean warehouseExists(String warehouseName) {
        try (LockCloseable lock = new LockCloseable(rwLock.readLock())) {
            return nameToWh.containsKey(warehouseName);
        }
    }

    public boolean warehouseExists(long warehouseId) {
        try (LockCloseable lock = new LockCloseable(rwLock.readLock())) {
            return idToWh.containsKey(warehouseId);
        }
    }

    public List<Long> getAllComputeNodeIds(String warehouseName) {
        Warehouse warehouse = getWarehouse(warehouseName);

        return getAllComputeNodeIds(warehouse.getId());
    }

    public List<Long> getAllComputeNodeIds(long warehouseId) {
        long workerGroupId = selectWorkerGroupInternal(warehouseId)
                .orElse(StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        return getAllComputeNodeIds(warehouseId, workerGroupId);
    }

    private List<Long> getAllComputeNodeIds(long warehouseId, long workerGroupId) {
        Warehouse warehouse = getWarehouse(warehouseId);

        try {
             List<Long> allNodeIds=GlobalStateMgr.getCurrentState().getStarOSAgent().getWorkersByWorkerGroup(workerGroupId);
            //return allNodeIds;

            //lihx add
            SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();

            List<ComputeNode> nodes = allNodeIds.stream()
                    .map(id -> systemInfoService.getBackendOrComputeNode(id)).collect(Collectors.toList());
            List<Long> newNodeIds = new java.util.ArrayList<>();
            for (ComputeNode node : nodes) {
                if (node.getWarehouseId()==warehouseId) {
                    newNodeIds.add(node.getId());
                }
            }
            return newNodeIds;

        } catch (StarRocksException e) {
            LOG.warn("Fail to get compute node ids from starMgr : {}", e.getMessage());
            return new ArrayList<>();
        }
    }

    public List<ComputeNode> getAliveComputeNodes(long warehouseId) {
        Optional<Long> workerGroupId = selectWorkerGroupInternal(warehouseId);
        if (workerGroupId.isEmpty()) {
            return new ArrayList<>();
        }
        return getAliveComputeNodes(warehouseId, workerGroupId.get());
    }

    private List<ComputeNode> getAliveComputeNodes(long warehouseId, long workerGroupId) {
        List<Long> computeNodeIds = getAllComputeNodeIds(warehouseId, workerGroupId);
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        List<ComputeNode> nodes = computeNodeIds.stream()
                .map(id -> systemInfoService.getBackendOrComputeNode(id))
                .filter(ComputeNode::isAlive).collect(Collectors.toList());
        return nodes;
    }

    public Long getComputeNodeId(Long warehouseId, LakeTablet tablet) {
        try {
            long workerGroupId = selectWorkerGroupInternal(warehouseId)
                    .orElse(StarOSAgent.DEFAULT_WORKER_GROUP_ID);
             Long nodeId=GlobalStateMgr.getCurrentState().getStarOSAgent()
                    .getPrimaryComputeNodeIdByShard(tablet.getShardId(), workerGroupId);
                          //lihx return nodeId;       
             //lihx begin
             SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
             ComputeNode computeNode = systemInfoService.getBackendOrComputeNode(nodeId);
              if (nodeId != null && computeNode.getWarehouseId() == warehouseId && computeNode.isAlive()) {
                 return nodeId;
              }

              List<Long> ids = GlobalStateMgr.getCurrentState().getStarOSAgent()
                    .getAllNodeIdsByShard(tablet.getShardId(), workerGroupId); 
             if (!ids.isEmpty()) {
                 java.util.Iterator it=ids.iterator();
                 while(it.hasNext()) {
                     nodeId = (Long)it.next(); 
                     ComputeNode computeNode2 = systemInfoService.getBackendOrComputeNode(nodeId);
                     if (nodeId != null && computeNode2.getWarehouseId() == warehouseId && computeNode2.isAlive()){
                          return nodeId;
                         }
                     }
                 }
              List<Long> allNodeIds=getAllComputeNodeIds(warehouseId);
             if (!allNodeIds.isEmpty()) {
                 nodeId = RandomLongFromList.getRandomElement(allNodeIds);
                 ComputeNode computeNode2 = systemInfoService.getBackendOrComputeNode(nodeId);
                if(computeNode2.isAlive()){ 
                   return nodeId;
                }else{
                    for(Long tmpnodeId:allNodeIds){
                        ComputeNode tmpcomputeNode = systemInfoService.getBackendOrComputeNode(tmpnodeId);
                        if(tmpcomputeNode.isAlive()){
                            return tmpnodeId;
                        } 
                    }
                }
             } else {
                 LOG.warn("get compute node id to tablet {} fail, no alive compute node in warehouse {}.", tablet.getId(), warehouseId);
                 return null;
             }
             //lihx end

        } catch (StarRocksException e) {
            LOG.warn("get compute node id to tablet {} fail,, no alive compute node in warehouse {}, error: {}.", tablet.getId(), warehouseId,e.getMessage());
            return null;
        }
        LOG.warn("get compute node id to tablet {} fail, no alive compute node in warehouse {}.", tablet.getId(), warehouseId);
        return null;
    }

    public Long getComputeNodeId(String warehouseName, LakeTablet tablet) 
    {
        Warehouse warehouse = getWarehouse(warehouseName);
        return getComputeNodeId(warehouse.getId(), tablet);//lihx
    }

    public Long getAliveComputeNodeId(long warehouseId, LakeTablet tablet) {
        try {
            long workerGroupId = selectWorkerGroupInternal(warehouseId).orElse(StarOSAgent.DEFAULT_WORKER_GROUP_ID);

            List<Long> nodeIds = GlobalStateMgr.getCurrentState().getStarOSAgent()
                    .getAllNodeIdsByShard(tablet.getShardId(), workerGroupId);
            
             /*

            Long nodeId = nodeIds.stream().filter(id ->
                            GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().checkBackendAlive(id) ||
                                    GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                                            .checkComputeNodeAlive(id))
                    .findFirst()
                    .orElse(null);
            return nodeId;
            */
             SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();  
            if (!nodeIds.isEmpty()) {
                 java.util.Iterator it=nodeIds.iterator();
                 while(it.hasNext()) {
                     Long nodeId = (Long)it.next(); 
                     ComputeNode computeNode2 = systemInfoService.getBackendOrComputeNode(nodeId);
                        if (nodeId != null && computeNode2!=null && computeNode2.getWarehouseId() == warehouseId && computeNode2.isAlive()){
                          return nodeId;
                         }
                     }
              }
             List<Long> allNodeIds=getAllComputeNodeIds(warehouseId);
             if (!allNodeIds.isEmpty()) {
                 Long nodeId = RandomLongFromList.getRandomElement(allNodeIds);
                 ComputeNode computeNode2 = systemInfoService.getBackendOrComputeNode(nodeId);
                if(computeNode2.isAlive()){ 
                   return nodeId;
                }else{
                    for(Long tmpnodeId:allNodeIds){
                        ComputeNode tmpcomputeNode = systemInfoService.getBackendOrComputeNode(tmpnodeId);
                        if(tmpcomputeNode.isAlive()){
                            return tmpnodeId;
                        } 
                    }
                }
             } else {
                 LOG.warn("get alive compute node id to tablet {} fail, no alive compute node in warehouse {}.", tablet.getId(), warehouseId);
                 return null;
             }
        } catch (StarRocksException e) {
            LOG.warn("get alive compute node id to tablet {} fail, no alive compute node in warehouse {}, error: {}.", tablet.getId(), warehouseId,e.getMessage());
            return null;
        }
        LOG.warn("get alive compute node id to tablet {} fail, no alive compute node in warehouse {}.", tablet.getId(), warehouseId);
        return null;
    }

    public List<Long> getAllComputeNodeIdsAssignToTablet(Long warehouseId, LakeTablet tablet) {
        try {
            long workerGroupId = selectWorkerGroupInternal(warehouseId).orElse(StarOSAgent.DEFAULT_WORKER_GROUP_ID);
             List<Long> oldids=GlobalStateMgr.getCurrentState().getStarOSAgent()
                    .getAllNodeIdsByShard(tablet.getShardId(), workerGroupId);
                         //lihx return ids;
             //lihx begin
             List<Long> newids=new java.util.ArrayList<>();
            for(Long id:oldids)
               { 
                SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                if(systemInfoService.getBackendOrComputeNode(id).getWarehouseId()==warehouseId){
                    newids.add(id);
                }
            }
            if(newids.size()>0) {
                return newids;
            }

            List<Long> allNodeIds=getAllComputeNodeIds(warehouseId); 
            return allNodeIds;
             //lihx end        
        } catch (StarRocksException e) {
            LOG.warn("get all compute node ids assign to tablet {} fail {}.", tablet.getId(), e.getMessage());
            return null;
        }
    }

    public ComputeNode getComputeNodeAssignedToTablet(String warehouseName, LakeTablet tablet) {
        Warehouse warehouse = getWarehouse(warehouseName);
        return getComputeNodeAssignedToTablet(warehouse.getId(), tablet);
    }

    public ComputeNode getComputeNodeAssignedToTablet(Long warehouseId, LakeTablet tablet) {
        Long computeNodeId = getComputeNodeId(warehouseId, tablet);
        if (computeNodeId == null) {
            Warehouse warehouse = idToWh.get(warehouseId);
            throw ErrorReportException.report(ErrorCode.ERR_NO_NODES_IN_WAREHOUSE,
                    String.format("name: %s", warehouse.getName()));
        }
        Preconditions.checkNotNull(computeNodeId);
        return GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendOrComputeNode(computeNodeId);
    }

    private final AtomicInteger nextComputeNodeIndex = new AtomicInteger(0);

    public AtomicInteger getNextComputeNodeIndexFromWarehouse(long warehouseId) {
        return nextComputeNodeIndex;
    }

    public Warehouse getCompactionWarehouse() {
        return getWarehouse(DEFAULT_WAREHOUSE_ID);
    }

    public Warehouse getBackgroundWarehouse() {
        return getWarehouse(DEFAULT_WAREHOUSE_ID);
    }

    public Optional<Long> selectWorkerGroupByWarehouseId(long warehouseId) {
        Optional<Long> workerGroupId = selectWorkerGroupInternal(warehouseId);
        if (workerGroupId.isEmpty()) {
            return workerGroupId;
        }

        List<ComputeNode> aliveNodes = getAliveComputeNodes(warehouseId, workerGroupId.get());
        if (CollectionUtils.isEmpty(aliveNodes)) {
            Warehouse warehouse = getWarehouse(warehouseId);
            LOG.warn("there is no alive workers in warehouse: " + warehouse.getName());
            return Optional.empty();
        }

        return workerGroupId;
    }

    public long getWarehouseResumeTime(long warehouseId) {
        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            Warehouse warehouse = idToWh.get(warehouseId);
            if (warehouse == null) {
                return -1;
            } else {
                return warehouse.getResumeTime();
            }
        }
    }

    private Optional<Long> selectWorkerGroupInternal(long warehouseId) {
        Warehouse warehouse = getWarehouse(warehouseId);
        List<Long> ids = warehouse.getWorkerGroupIds();
        if (CollectionUtils.isEmpty(ids)) {
            LOG.warn("failed to get worker group id from warehouse {}", warehouse);
            return Optional.empty();
        }

        return Optional.of(ids.get(0));
    }

    public void createWarehouse(CreateWarehouseStmt stmt) throws DdlException {
        throw new DdlException("Multi-Warehouse is not implemented");
    }

    public void dropWarehouse(DropWarehouseStmt stmt) throws DdlException {
        throw new DdlException("Multi-Warehouse is not implemented");
    }

    public void suspendWarehouse(SuspendWarehouseStmt stmt) throws DdlException {
        throw new DdlException("Multi-Warehouse is not implemented");
    }

    public void resumeWarehouse(ResumeWarehouseStmt stmt) throws DdlException {
        throw new DdlException("Multi-Warehouse is not implemented");
    }

    public void alterWarehouse(AlterWarehouseStmt stmt) throws DdlException {
        throw new DdlException("Multi-Warehouse is not implemented");
    }

    public Set<String> getAllWarehouseNames() {
        return Sets.newHashSet(DEFAULT_WAREHOUSE_NAME);
    }

    public void replayCreateWarehouse(Warehouse warehouse) {

    }

    public void replayDropWarehouse(DropWarehouseLog log) {

    }

    public void replayAlterWarehouse(Warehouse warehouse) {

    }

    public void save(ImageWriter imageWriter) throws IOException, SRMetaBlockException {
    }

    public void load(SRMetaBlockReader reader)
            throws SRMetaBlockEOFException, IOException, SRMetaBlockException {
        // Create the default warehouse during the WarehouseManager::load() invoked by loadImage()
        // The default_warehouse is not persisted through WarehouseManager::save(), but some of the image loads and
        // postImageLoad actions may depend on default_warehouse to perform actions.
        // The default_warehouse must be ready before postImageLoad.
        initDefaultWarehouse();
    }

    public void addWarehouse(Warehouse warehouse) {
        try (LockCloseable ignored = new LockCloseable(rwLock.writeLock())) {
            nameToWh.put(warehouse.getName(), warehouse);
            idToWh.put(warehouse.getId(), warehouse);
        }
    }
        public String getDbAndTableNameByTabletId(long tabletId) {//lihx
        com.starrocks.catalog.TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        com.starrocks.catalog.TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
        String dbAndTableName = "";
        if (tabletMeta == null) {
            return dbAndTableName;
        }

        com.starrocks.catalog.Database db = GlobalStateMgr.getCurrentState().getDb(tabletMeta.getDbId());
        if (db == null) {
            return dbAndTableName;
        }

        com.starrocks.catalog.Table table = db.getTable(tabletMeta.getTableId());
        if (table == null) {
            return dbAndTableName;
        }
        return db.getFullName()+"." + table.getName();
    }

}

   class RandomLongFromList {//lihx
    public static Long getRandomElement(List<Long> list) {
        if (list == null || list.isEmpty()) {
            return null;
        }

        return list.stream()
                .skip(java.util.concurrent.ThreadLocalRandom.current().nextInt(list.size()))
                .findFirst()
                .orElse(null);
    }

}
