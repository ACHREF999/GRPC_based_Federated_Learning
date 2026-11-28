import grpc
import threading
from concurrent import futures


import task_pb2
import task_pb2_grpc


## in this server i start an endpoint and listen for participants registrations , and manager task subs

    # string userId = 1 ;
    # string datasetId = 2 ;
    # GPUs gpu = 3;
    # string join_secret = 4;
    # repeated string dataset_tags = 5;

TEMP_JOIN_SECRET  = 'OKOK'

class Particpant:

    def __init__(self,userId,datasetId, gpu,join_secret,dataset_tags=[]):
        self.userId= userId;
        self.datasetId= datasetId;
        self.gpu= gpu;
        self.join_secret= join_secret;
        self.dataset_tags= dataset_tags;

    def __init__(self,request):
        self.userId= request.userId;
        self.datasetId= request.datasetId;
        self.gpu= request.gpu;
        self.join_secret= request.join_secret;
        self.dataset_tags= request.dataset_tags;

    
class TasksService(task_pb2_grpc.TasksServiceServicer):

    def __init__(self) -> None:
        self.participants = set()
        self.taskGroups = []

        self.lock = threading.Lock()

    def JoinNetwork(self, request, context):
        participant = Particpant(request);

        if(participant.join_secret == TEMP_JOIN_SECRET): 
            with self.lock : 
                self.participants.add(participant)
            
            return task_pb2.JoinResponse(userId=participant.userId , join=True)
        

        
        return task_pb2.JoinResponse(userId=participant.userId , join=False)




def serve():
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=20)
    )

    task_pb2_grpc.add_TasksServiceServicer_to_server(TasksService(),server )


    INSECURE_PORT = 50051
    server.add_insecure_port(f'[::]:{INSECURE_PORT}')

    print(f'SERVER LISTENING ON PORT {INSECURE_PORT}')
    server.start()

    server.wait_for_termination()




if __name__ == '__main__':
    serve()