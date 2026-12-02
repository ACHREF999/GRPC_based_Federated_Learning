import grpc
import threading
from concurrent import futures
import queue
import time

import task_pb2
import task_pb2_grpc


## in this server i start an endpoint and listen for participants registrations , and manager task subs

    # string userId = 1 ;
    # string datasetId = 2 ;
    # GPUs gpu = 3;
    # string join_secret = 4;
    # repeated string dataset_tags = 5;

TEMP_JOIN_SECRET  = 'OKOK'

    
def generate_id():
    return '32424'


# class Particpant:

#     def __init__(self,userId,datasetId, gpu,join_secret,dataset_tags=[],status='IDLE'):
#         self.userId= userId;
#         self.datasetId= datasetId;
#         self.gpu= gpu;
#         self.join_secret= join_secret;
#         self.dataset_tags= dataset_tags;
#         self.status= status;

#     def __init__(self,request):
#         self.userId= request.userId;
#         self.datasetId= request.datasetId;
#         self.gpu= request.gpu;
#         self.join_secret= request.join_secret;
#         self.dataset_tags= request.dataset_tags;
#         self.status= request.status;


class Participant : 

    def __init__(self,id,stream,datasetId, gpu,last_pulse=int(time.time()),dataset_tags=[],status='IDLE'):
        self.id = id
        self.stream = stream
        self.queue = queue.Queue()

        self.datasetId = datasetId;
        self.gpu = gpu;
        self.last_pulse = last_pulse ;

        self.dataset_tags = dataset_tags;
        self.status = status;




class ParticipantsManager : 

    def __init__(self):
        self.participants = set()
        self.lock = threading.Lock()

    def get_participant(self,p_id):
        for p in self.participants :
            if(p.id== p_id) :  return p
        
        return None



    def register(self,participant):
        if (self.get_participant(participant.id) != None ):
            raise ValueError(f'Participant already exists {participant.id}')
        
        self.participants.add(participant)
    
    def unregister(self,p_id):

        if ( ( p:= self.get_participant(p_id) ) == None ):
            raise ValueError(f'Participant Does Not  Exist {p_id}')
        
        self.participants.remove(p)
    



    def send_to(self,p_id , message):
        participant = self.get_participant(p_id)

        if (participant == None):
            raise ValueError(f'Participant Does Not  Exist {p_id}')
        
        participant.queue.push(message)






    
class TasksService(task_pb2_grpc.TasksServiceServicer):

    def __init__(self) -> None:
        self.participants = set()
        self.jobs = []

        self.lock = threading.Lock()

    # def JoinNetwork(self, request, context):
    #     participant = Particpant(request);

    #     if(participant.join_secret == TEMP_JOIN_SECRET): 
    #         with self.lock : 
    #             self.participants.add(participant)
            
    #         return task_pb2.JoinResponse(userId=participant.userId , join=True)
        

        
    #     return task_pb2.JoinResponse(userId=participant.userId , join=False)



    # def FetchTask(self, request, context):
    #     participant = [p for p in self.participants if p.userId == request.userId][0]
    #     task = [j for j in self.jobs if participant.userId in [t.userId for t in j.tasks]][0]
    #     return task_pb2.TaskResponse(userId=participant.userId,task=task)
    


    # def CreateJob(self, request, context):
        
    #     # we select the participants that can help in the 
    #     concerned_participants = [p for p in self.participants if p.status == 'IDLE' and p.dataset_tags.includes(request.jobTag)]

    #     # now we create a task per participant 

    #     tasks = []

    #     for cp in concerned_participants :
    #         task = task_pb2.Task(
    #             task_id = generate_id(),
    #             userId = cp.userId,
    #             task_type = request.job_type,
    #             training_config = request.training_config,
    #             lora_config = request.lora_config
    #         )
    #         tasks.append(task)
        

    #     with self.lock : 
    #         self.jobs.add({
    #             'job_id' : request.job_id,
    #             'job':request,
    #             'tasks' : tasks
    #         })

    #     return None;



    # def GetJob(self, request, context):
    #     requester , requested_job = request.manager_id, request.job_id

    #     return [job.job for job in self.jobs if job.job.manager_id == requester and job.job.job_id == requested_job][0] | None 




    # def StartTask(self, request_iterator, context): 
    #     print('task started : ' , request_iterator.task_id)
    #     with self.lock : 
    #         # now i upadte the state of the participant
    #         self.participants.update()
    #         # i also update teh status of the JOB and the status of tasks per job
    #         self.jobs.update()
        
    #     # we listen to the participant
    #     def recieve_messages():

    #         try:

    #             for message in request_iterator: 
    #                 # treat the message
    #                 """
    #                 if status = finished parse the content 
    #                 else just update our status on the 
    #                 """
    #                 pass
    #         except e:
    #             pass
            
        
    #     threading.Thread(
    #         target=recieve_messages,
    #         daemon=True
    #     ).start()



    




        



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