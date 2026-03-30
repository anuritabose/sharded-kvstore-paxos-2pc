package dslabs.paxos;

import com.google.common.base.Objects;
import dslabs.atmostonce.AMOCommand;
import dslabs.atmostonce.AMOResult;
import dslabs.framework.Address;
import dslabs.framework.Client;
import dslabs.framework.Command;
import dslabs.framework.Node;
import dslabs.framework.Result;
import java.util.HashMap;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import dslabs.shardmaster.ShardMaster;

@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
public final class PaxosClient extends Node implements Client {
  private final Address[] servers;

  // Your code here...
  private final Address clientaddress;
  public AMOCommand comm;
  private Result res;
  int sequenceNum=0;//initialize
  private PaxosRequest req;
  HashMap<Address,Integer> map2=new HashMap< Address,Integer>();//record (Address,seqNum)

  /* -----------------------------------------------------------------------------------------------
   *  Construction and Initialization
   * ---------------------------------------------------------------------------------------------*/
  public PaxosClient(Address address, Address[] servers) {
    super(address);
    this.servers = servers;
    this.clientaddress=address;
  }

  @Override
  public synchronized void init() {
    // No need to initialize
  }

  /* -----------------------------------------------------------------------------------------------
   *  Client Methods
   * ---------------------------------------------------------------------------------------------*/
  @Override
  public synchronized void sendCommand(Command operation) {
    // Your code here...
    //Command com = (Command) operation;
    sequenceNum++;
    this.comm= new AMOCommand(operation,sequenceNum,this.clientaddress);
    req=new PaxosRequest(comm);
    for(Address add:servers){//send to all replicas
      this.send(req,add);
    }
    this.set(new ClientTimer(comm),ClientTimer.CLIENT_RETRY_MILLIS);
  }

  @Override
  public synchronized boolean hasResult() {
    // Your code here...
    return Objects.equal(map2.get(clientaddress),AMOCommand.getSequenceNum(comm));
  }

  @Override
  public synchronized Result getResult() throws InterruptedException {
    // Your code here...
    while (!hasResult()) {
      this.wait();
    }
    return res;
  }

  /* -----------------------------------------------------------------------------------------------
   * Message Handlers
   * ---------------------------------------------------------------------------------------------*/
  private synchronized void handlePaxosReply(PaxosReply m, Address sender) {
    Result r = m.result();
    System.out.println("Result: " + r);

    if (r instanceof AMOResult) {
        // If already AMOResult
        AMOResult ar = (AMOResult) r;
        this.res = ar;

        if (!Objects.equal(map2.get(AMOResult.getAddress(ar)), AMOResult.getSequenceNum(ar))) {
            map2.put(AMOResult.getAddress(ar), AMOResult.getSequenceNum(ar));
        }
    } else if (r instanceof ShardMaster.Ok || r instanceof ShardMaster.Error) {
        // Directly a ShardMaster result, store as-is
        this.res = r;
    } else {
        throw new IllegalStateException("Unexpected result type: " + r.getClass());
    }

    notifyAll();
}








  /* -----------------------------------------------------------------------------------------------
   *  Timer Handlers
   * ---------------------------------------------------------------------------------------------*/
  private synchronized void onClientTimer(ClientTimer t) {
    AMOCommand comm = t.command();
    // If we already got a reply, don't resend
    if (hasResult()) {
        return;
    }
    // Resend the last PaxosRequest to all servers
    for (Address add : servers) {
        send(req, add);
    }
    // Schedule a new retry timer
    set(new ClientTimer(comm), ClientTimer.CLIENT_RETRY_MILLIS);
  }

}