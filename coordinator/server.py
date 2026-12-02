import grpc
import threading
from concurrent import futures
import queue
import time

import task_pb2
import task_pb2_grpc

TEMP_JOIN_SECRET  = 'OKOK'

    
def generate_id():
    return '32424'




class Participant : 

    def __init__(self,id,stream,datasetId, gpu,last_pulse=int(time.time()),dataset_tags=[],status='IDLE'):
        self.id = id
        self.stream = stream
        self.queue = queue.Queue()

        self.gpu = gpu;
        self.datasetId = datasetId;
        self.dataset_tags = dataset_tags;

        self.last_pulse = last_pulse ;
        self.status = status;




class ParticipantsManager : 

    def __init__(self):
        self.participants = set()
        self.lock = threading.Lock()

    def get_participant(self,p_id):
        for p in self.participants :
            if(p.id== p_id) :  return p
        
        return None

    def get_needed_participnts(self,tag):
        p_ids = []

        with self.lock:
            for p in self.participants:
                if (tag in p.dataset_tags and p.status == 'IDLE') :
                    p_ids.append(p.id)


        return p_ids

    def register(self,participant):
        if (self.get_participant(participant.id) != None ):
            raise ValueError(f'Participant already exists {participant.id}')
        with self.lock : 
            self.participants.add(participant)
    
    def unregister(self,p_id):

        if ( ( p:= self.get_participant(p_id) ) == None ):
            raise ValueError(f'Participant Does Not  Exist {p_id}')
        with self.lock : 
            self.participants.remove(p)
    
    def send_to(self,p_id , message):
        participant = self.get_participant(p_id)

        if (participant == None):
            raise ValueError(f'Participant Does Not  Exist {p_id}')
        
        participant.queue.push(message)


    def assign_task(self,p_id,task):
        p = self.get_participant(p_id)
        if (p==None):
            raise ValueError(f'Participant not existing : {p_id} ')
        
        if (p.status != 'IDLE') :
            raise ValueError(f'Participant not free {p_id}')
        
        
        message = task_pb2.Task(task_id=task.id,user_id=task.p_id,task_type=task.task_type,training_config=task.training_config,lora_config=task.lora_config)
        
        
        self.send_to(p_id,message)

        pass


class Task : 

    def __init__(self, id, p_id, task_type, status, training_config, lora_config=None):
        self.id = id
        self.p_id = p_id
        self.task_type = task_type
        self.training_config = training_config
        self.lora_config = lora_config
        
        self.status = status




class Job : 

    def __init__(self, id, manager_id, job_type, status, tasks=[]):
        self.id = id
        self.manager_id = manager_id
        self.tasks = tasks
        self.job_type = job_type

        self.status = status





class TrainingManager : 
    def __init__(self):
        self.jobs = set()
        self.lock = threading.Lock()
    

    def get_job(self,j_id):
        for j in self.jobs :
            if(j.id== j_id) :  return j
        
        return None



    def register(self,job,p_ids):
        if (self.get_job(job.id) != None ):
            raise ValueError(f'Job already exists {job.id}')
        
        tasks = []
        for p_id in p_ids :
            task = Task(generate_id(),p_id,job.job_type,'PENDING',job.training_config,job.lora_config)
            tasks.append(task)

        job.tasks = tasks
        
        with self.lock : 
            self.jobs.add(job)
        
        # save to db here ?

        return job
    

    def start_job(self,j_id):
        # for each participant assign the task a
        j = self.get_job(j_id)
        for task in j.tasks :
            pass 
            
        pass



    
class TasksService(task_pb2_grpc.TasksServiceServicer):

    def __init__(self) -> None:
        self.participantsManager = ParticipantsManager()
        self.trainingManager = TrainingManager()
        self.jobs = []

        self.lock = threading.Lock()

    def JoinNetwork(self, stream, context):
        participant = None
        
        # backgrounding the listen
        def handler():
                
            try: 
                while stream is open :
                    message = stream.receive()

                    match message.payload:
                        case task_pb2.JoinRequest:
                            # first join
                            candidate_participant = Participant(id=message.id,stream=stream,datasetId=message.datasetId,gpu=message.gpu,dataset_tags=message.dataset_tags)

                            self.participantsManager.register(candidate_participant)

                            participant = candidate_participant

                            stream.send(task_pb2.JoinResponse(user_id=participant.id,accepted=True,message='Welcome'))

                            break;
                        case task_pb2.TaskComms :
                            # comms
                            # so we send the task with status pending , 
                            # we get the ack and we set it active in our end

                            break;
                        case task_pb2.Heartbeat:
                            # heartBeat
                            
                            break;
                        case _ : 
                            # unkown
                            break;
            finally :
                self.participantsManager.send_to(participant.id,None);
                # the None is a signal to unregister the participant
            
            threading.Thread(target=handler,daemon=True).start()

        # slinging the send
        while context.is_active():
            try:
                message = participant.queue.get(timeout=0.5)
            except queue.Empty:
                continue;
            if message is None:
                self.participantsManager.unregister(p_id=participant.id)
                break;
            yield message


    def CreateJob(self, request, context):
        p_ids = self.participantsManager.get_needed_participnts(request.tag)
        


        #Training Manager will take care of tasks creation
        job = Job(generate_id(),request.manager_id,'PENDING',None)

        job = self.trainingManager.register(job,p_ids=p_ids)


    def StartJob(self,request,context):
        j = self.jobsManager.get_job(request.job_id)
        # or I can instantiate the tasks here ??
        for task in j.tasks : 
            self.participantsManager.send_to(task.p_id,task)
    

    def GetJob(self, request, context):
        return super().GetJob(request, context)

        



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