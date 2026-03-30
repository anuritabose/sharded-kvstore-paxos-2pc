package dslabs.shardmaster;

import dslabs.framework.Address;
import dslabs.framework.Application;
import dslabs.framework.Command;
import dslabs.framework.Result;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Logger;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.MutablePair;


@ToString
@EqualsAndHashCode
public final class ShardMaster implements Application {
  public static final int INITIAL_CONFIG_NUM = 0;

  private final int numShards;

  // Your code here...
  private int config_num;
  private HashMap<Integer,Integer> current_config=new HashMap<>();
  private HashMap<Integer,HashMap<Integer,Integer>> config_records= new HashMap<>();//records[config_num]:groupId
  Set<Integer> setGroupId=new HashSet<>();
  private HashMap<Integer,Set<Integer>> config_groups=new HashMap<>();//record[index=config_num]:existing group
  private HashMap<Integer,Set<Address>> group_records=new HashMap<>();//records[groupId]:server address
  private static int group_num=0;
  // Shard assignment: shard number -> groupId
  private Map<Integer, HashMap<Integer, Pair<Set<Address>, Set<Integer>>>> configurations = new HashMap<>();

  private int latestConfigNum = -1; // Latest config number


  public ShardMaster(int numShards) {
    this.numShards = numShards;
  }

  public interface ShardMasterCommand extends Command {}

  @Data
  public static final class Join implements ShardMasterCommand {
    private final int groupId;
    private final Set<Address> servers;
  }

  @Data
  public static final class Leave implements ShardMasterCommand {
    private final int groupId;
  }

  @Data
  public static final class Move implements ShardMasterCommand {
    private final int groupId;
    private final int shardNum;
  }

  @Data
  public static final class Query implements ShardMasterCommand {
    private final int configNum;

    @Override
    public boolean readOnly() {
      return true;
    }
  }

  public interface ShardMasterResult extends Result {}

  @Data
  public static final class Ok implements ShardMasterResult {}

  @Data
  public static final class Error implements ShardMasterResult {}

  @Data
  public static final class ShardConfig implements ShardMasterResult {
    private final int configNum;

    // groupId -> <group members, shard numbers>
    private final Map<Integer, Pair<Set<Address>, Set<Integer>>> groupInfo;
  }

  @Override
  public Result execute(Command command) {
    if (command instanceof Join) {
        Join join = (Join) command;
        return addToConfiguration(join.groupId, join.servers);
    }

    if (command instanceof Leave) {
        Leave leave = (Leave) command;
        return removeFromConfiguration(leave.groupId);
    }

    if (command instanceof Move) {
        Move move = (Move) command;
        return moveShardToGroup(move.shardNum, move.groupId);
    }

    if (command instanceof Query) {
        Query query = (Query) command;
        int configNum = query.configNum;
        if (configNum > latestConfigNum || configNum == -1) {
            configNum = latestConfigNum;
        }
        if (configNum < 0 || !configurations.containsKey(configNum)) {
            return new Error();
        }
        return new ShardConfig(configNum, configurations.get(configNum));
    }

    throw new IllegalArgumentException();
  }

  private Result addToConfiguration(Integer groupId, Set<Address> servers) {
    int newConfigNum = latestConfigNum + 1;
    HashMap<Integer, Pair<Set<Address>, Set<Integer>>> newConfig;

    if (latestConfigNum == -1) {
        newConfig = new HashMap<>();
    } else {
        if (!configurations.containsKey(latestConfigNum)) {
            return new Error();
        }
        newConfig = deepCopy(configurations.get(latestConfigNum));
    }

    if (newConfig.containsKey(groupId)) {
        // ⚡ Check idempotency
        if (newConfig.get(groupId).getLeft().equals(servers)) {
            return new Ok(); // Already joined
        }
        return new Error(); // Conflict (same groupId, different servers)
    }

    // Actually add the new group
    newConfig.put(groupId, new MutablePair<>(servers, new HashSet<>()));

    rebalanceShards(newConfig);

    configurations.put(newConfigNum, newConfig);
    latestConfigNum = newConfigNum;
    return new Ok();
  }


  private Result removeFromConfiguration(Integer groupId) {
    if (latestConfigNum == -1 || !configurations.containsKey(latestConfigNum)) {
        return new Error();
    }

    HashMap<Integer, Pair<Set<Address>, Set<Integer>>> oldConfig = configurations.get(latestConfigNum);

    if (!oldConfig.containsKey(groupId)) {
        return new Ok(); // ⚡ Idempotent leave: already removed
    }

    int newConfigNum = latestConfigNum + 1;
    HashMap<Integer, Pair<Set<Address>, Set<Integer>>> newConfig = deepCopy(oldConfig);

    // Move the shards of the leaving group
    List<Integer> shardsToMove = new ArrayList<>(newConfig.get(groupId).getRight());
    newConfig.remove(groupId);

    if (newConfig.isEmpty()) {
        configurations.put(newConfigNum, newConfig);
        latestConfigNum = newConfigNum;
        return new Ok();
    }

    redistributeShards(newConfig, shardsToMove);

    configurations.put(newConfigNum, newConfig);
    latestConfigNum = newConfigNum;
    return new Ok();
  }

  
  public static HashMap<Integer,Integer> countHashMap(HashMap<Integer,Integer> current_config){
    HashMap<Integer,Integer> count_group=new HashMap<>();
    for (Integer groupId : current_config.values()) {
      if (!Objects.equals(groupId,null)) {//skip the null
        count_group.put(groupId, count_group.getOrDefault(groupId, 0) + 1);
      }
    }
    return count_group;
  }
  public static int findMaxOrMinValue(HashMap<Integer,Integer> count_group,Boolean findMax){
    //count current configuration's group number
    //HashMap<Integer,Integer> count_group=countHashMap(current_config);
    int key;
    Integer extremumValue = null;
    Integer extremumKey = null;
    for (Map.Entry<Integer, Integer> entry : count_group.entrySet()) {
      Integer value = entry.getValue();
      if (extremumValue == null || (findMax && value > extremumValue)
          || (!findMax && value < extremumValue)) {
        extremumValue = value;//occurrence times
        extremumKey = entry.getKey();//groupId
      }
    }
    if(extremumValue!=null){
      key=extremumKey;
    }else{
      key=0;//error
    }
    return key;//groupId
  }
  public static int findKey(HashMap<Integer,Integer> config,int sourceValue){
    for (Map.Entry<Integer, Integer> entry : config.entrySet()) {
      Integer value = entry.getValue();
      if (!Objects.equals(value, null) && value.equals(sourceValue)) {
        return entry.getKey();//shard number
      }
    }
    return 0;//error
  }
  public static void checkBalance(HashMap<Integer,Integer> backup_config,Set<Integer> setGroupId){
    //check if need re-balance
    boolean check=true;
    while(check){
      HashMap<Integer,Integer> count_group=countHashMap(backup_config);
      for(Integer id:setGroupId){
        if(!count_group.containsKey(id)){
          count_group.put(id,0);
        }
      }
      int max=count_group.get(findMaxOrMinValue(count_group,true));//max occurrence
      int min=count_group.get(findMaxOrMinValue(count_group,false));//min occurrence
      if(max-min>1){
        backup_config.put(findKey(backup_config,findMaxOrMinValue(count_group,true))
            , findMaxOrMinValue(count_group,false));
      } else{
        check=false;
      }
    }
  }

  private Map<Integer, Pair<Set<Address>, Set<Integer>>> groupInfo(
        HashMap<Integer, Integer> config, Set<Integer> groupIds) {
    Map<Integer, Pair<Set<Address>, Set<Integer>>> groupInfo = new HashMap<>();
    for (int groupId : groupIds) {
        Set<Integer> shardNums = new HashSet<>();
        for (Entry<Integer, Integer> entry : config.entrySet()) {
            if (Objects.equals(entry.getValue(), groupId)) {
                shardNums.add(entry.getKey());
            }
        }
        groupInfo.put(groupId, Pair.of(group_records.get(groupId), shardNums));
    }
    return groupInfo;
  }

  private void redistributeShards(HashMap<Integer, Pair<Set<Address>, Set<Integer>>> config, List<Integer> freeShards) {
    int totalGroups = config.size();
    Collections.sort(freeShards);
    
    int idx = 0;
    List<Integer> sortedGids = new ArrayList<>(config.keySet());
    Collections.sort(sortedGids);
    for (int shard : freeShards) {
        int gid = sortedGids.get(idx % totalGroups);
        config.get(gid).getRight().add(shard);
        idx++;
    }
}

private void rebalanceShards(HashMap<Integer, Pair<Set<Address>, Set<Integer>>> config) {
  List<Integer> allShards = new ArrayList<>();
  for (Pair<Set<Address>, Set<Integer>> entry : config.values()) {
      allShards.addAll(entry.getRight());
      entry.getRight().clear();
  }
  Collections.sort(allShards);
  
  int totalGroups = config.size();
  int idx = 0;
  List<Integer> sortedGids = new ArrayList<>(config.keySet());
  Collections.sort(sortedGids);
  for (int shard : allShards) {
      int gid = sortedGids.get(idx % totalGroups);
      config.get(gid).getRight().add(shard);
      idx++;
  }
}

private HashMap<Integer, Pair<Set<Address>, Set<Integer>>> deepCopy(HashMap<Integer, Pair<Set<Address>, Set<Integer>>> original) {
  HashMap<Integer, Pair<Set<Address>, Set<Integer>>> copy = new HashMap<>();
  for (Map.Entry<Integer, Pair<Set<Address>, Set<Integer>>> entry : original.entrySet()) {
      Set<Address> serversCopy = new HashSet<>(entry.getValue().getLeft());
      Set<Integer> shardsCopy = new HashSet<>(entry.getValue().getRight());
      copy.put(entry.getKey(), new MutablePair<>(serversCopy, shardsCopy));
  }
  return copy;
}

private Result moveShardToGroup(int shardNum, int groupId) {
  if (latestConfigNum == -1 || !configurations.containsKey(latestConfigNum)) {
      return new Error();
  }
  HashMap<Integer, Pair<Set<Address>, Set<Integer>>> oldConfig = configurations.get(latestConfigNum);
  int newConfigNum = latestConfigNum + 1;
  HashMap<Integer, Pair<Set<Address>, Set<Integer>>> newConfig = deepCopy(oldConfig);

  for (Pair<Set<Address>, Set<Integer>> groupData : newConfig.values()) {
      groupData.getRight().remove(shardNum);
  }

  if (!newConfig.containsKey(groupId)) {
      return new Error();
  }
  newConfig.get(groupId).getRight().add(shardNum);

  configurations.put(newConfigNum, newConfig);
  latestConfigNum = newConfigNum;

  return new Ok();
}


}





// @Override
// public Result execute(Command command) {
//   if (command instanceof Join) {
//     Join join = (Join) command;

//     // Create backup of current config
//     HashMap<Integer, Integer> backup_config = new HashMap<>(current_config);

//     // If the groupId already exists, immediately return Error
//     if (group_records.containsKey(join.groupId)) {
//         return new Error();
//     }

//     // Otherwise: Add the new groupId
//     if (config_records.isEmpty() && setGroupId.isEmpty()) { // first ever join
//         config_num = INITIAL_CONFIG_NUM;
//         for (int i = 1; i <= numShards; i++) {
//             backup_config.put(i, join.groupId);
//         }
//     } else {
//         // Otherwise, redistribute shards
//         setGroupId.add(join.groupId);
//         int totalGroups = setGroupId.size();
//         int target = numShards / totalGroups;
//         int remainder = numShards % totalGroups;

//         List<Integer> sortedGids = new ArrayList<>(setGroupId);
//         Collections.sort(sortedGids);

//         Map<Integer, Integer> desired = new HashMap<>();
//         for (int i = 0; i < sortedGids.size(); i++) {
//             desired.put(sortedGids.get(i), target + (i < remainder ? 1 : 0));
//         }

//         // Calculate excess shards
//         List<Integer> excessShards = new ArrayList<>();
//         Map<Integer, Integer> shardCount = new HashMap<>();
//         for (int gid : backup_config.values()) {
//             shardCount.put(gid, shardCount.getOrDefault(gid, 0) + 1);
//         }

//         for (Map.Entry<Integer, Integer> entry : shardCount.entrySet()) {
//             int gid = entry.getKey();
//             int count = entry.getValue();
//             int allowed = desired.getOrDefault(gid, 0);
//             if (count > allowed) {
//                 for (int i = 0; i < count - allowed; i++) {
//                     for (Map.Entry<Integer, Integer> shardEntry : backup_config.entrySet()) {
//                         if (shardEntry.getValue().equals(gid)) {
//                             excessShards.add(shardEntry.getKey());
//                             backup_config.remove(shardEntry.getKey());
//                             break;
//                         }
//                     }
//                 }
//             }
//         }

//         // Assign excess shards to the new group
//         for (int shard : excessShards) {
//             for (int gid : sortedGids) {
//                 int assigned = (int) backup_config.values().stream().filter(v -> v.equals(gid)).count();
//                 if (assigned < desired.get(gid)) {
//                     backup_config.put(shard, gid);
//                     break;
//                 }
//             }
//         }
//     }

//     // Update configuration
//     config_num++;
//     current_config = backup_config;
//     config_records.put(config_num, new HashMap<>(current_config));
//     config_groups.put(config_num, new HashSet<>(setGroupId));
//     group_records.put(join.groupId, join.servers);

//     return new Ok();  
//   }


//   if (command instanceof Leave) {
//     Leave leave = (Leave) command;

//     // Your code here...
//     HashMap<Integer,Integer> backup_config=new HashMap<>(current_config);
//     if(!backup_config.containsValue(leave.groupId)||!setGroupId.contains(leave.groupId)){
//       return new Error();
//     }
//     else{
//       setGroupId.remove(leave.groupId); // Remove the group ID from the set
//       group_num=setGroupId.size();
//       //group_num--;
//       HashMap<Integer,Integer> count_group=countHashMap(backup_config);//count occurrence of each groupId
//       int even=count_group.get(leave.groupId);
//       for(Integer num:backup_config.keySet()){//remove the groupId to null
//         if(Objects.equals(backup_config.get(num),leave.groupId)){
//           backup_config.put(num,null);
//         }
//       }
//       HashMap<Integer,Integer> newcount_group=countHashMap(backup_config);
//       while(even>0){
//         int number=findMaxOrMinValue(newcount_group,false);//groupId
//         //int num=findKey(backup_config,number);//shard number
//         //System.out.print("num: "+ num);
// //          if(Objects.equals(num,0)){
// //            return new Error();//should not happen
// //          }
//         for(Integer index:backup_config.keySet()){
//           if(Objects.equals(backup_config.get(index),null)){//replace null to the smallest occurrence groupId
//             backup_config.put(index,number);
//             even--;
//             break;
//           }
//         }
//       }
//       checkBalance(backup_config,setGroupId);
//       config_num++;
//       current_config=backup_config;
//       Logger.getLogger("").info("current_config after leave: " + current_config);
//       config_records.put(config_num,new HashMap<>(current_config));
//       Logger.getLogger("").info("config_records: " + config_records);
//       config_groups.put(config_num, new HashSet<>(setGroupId));
//       Logger.getLogger("").info("config_groups: " + config_groups);
//       return new Ok();
//     }
//   }

//   if (command instanceof Move) {
//     Move move = (Move) command;

//     // Check if target group exists
//     if (!setGroupId.contains(move.groupId)) {
//         return new Error();  // Trying to move to a non-existent group → invalid
//     }

//     // Check if shard already at the right group
//     Integer currentGroup = current_config.get(move.shardNum);
//     if (Objects.equals(currentGroup, move.groupId)) {
//         // Already moved correctly → just return Ok
//         return new Ok();
//     }

//     // Otherwise, move the shard
//     HashMap<Integer, Integer> backup_config = new HashMap<>(current_config);
//     backup_config.put(move.shardNum, move.groupId);
//     config_num++;
//     current_config = backup_config;

//     Logger.getLogger("").info("current_config after move: " + current_config);
//     config_records.put(config_num, new HashMap<>(current_config));
//     config_groups.put(config_num, new HashSet<>(setGroupId));

//     return new Ok();
//   }


//   if (command instanceof Query) {
//     Query query = (Query) command;

//     // Your code here...
//     if(config_records.isEmpty()){
//       return new Error();
//     }

//     else{
//       HashMap<Integer,Integer>config;
//       int num;
//       Map<Integer, Pair<Set<Address>, Set<Integer>>> groupInfo=new HashMap<>();// groupId -> <group members, shard numbers>
//       Logger.getLogger("").info("config_num: " + config_num);
//       if(query.configNum>config_num||Objects.equals(query.configNum,-1)){//get config
//         config=config_records.get(config_num);
//         num=config_num;

//       }
//       else{
//         config=config_records.get(query.configNum);
//         num= query.configNum;;
//       }
//       //Logger.getLogger("").info("config_groups: " + config_groups);
//       //Logger.getLogger("").info("config in shardmaster: " + config);
//       //Logger.getLogger("").info("config_num is: " + num);
//       //System.out.print(num);
//       if(Objects.equals(config_records.get(num),null)||Objects.equals(config_groups.get(num),null)||Objects.equals(config,null)){
//         Logger.getLogger("").info("num: " + num);
//         Logger.getLogger("").info("config_records: " + config_records);
//         Logger.getLogger("").info("config_groups: " + config_groups);
//         Logger.getLogger("").info("config in shardmaster: " + config);
//         return new Error();
//       }
//       else{
//         for (int groupId : config_groups.get(num)) {
//           if (groupInfo.containsKey(groupId)) {
//             continue;
//           }
//           Set<Integer> shardNum = new HashSet<>();
//           for (int j = 1; j <= numShards; j++) {
//             if (Objects.equals(config.get(j), groupId)) {
//               shardNum.add(j);
//             }
//           }
// //        if(shardNum.isEmpty()){//set no leave but be removed groupId's shardNum to be null
// //          shardNum=null;
// //        }
//           Pair<Set<Address>, Set<Integer>> pair=Pair.of(group_records.get(groupId),shardNum);
//           groupInfo.put(groupId,pair);
//         }

//         if(query.configNum>config_num||Objects.equals(query.configNum,-1)){//return
//           return new ShardConfig(config_num,groupInfo);
//         } else{
//           return new ShardConfig(query.configNum,groupInfo);
//         }
//       }
//     }
//   }

//   throw new IllegalArgumentException();
// }
