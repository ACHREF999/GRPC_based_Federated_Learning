
import grpc
import task_pb2
import task_pb2_grpc

SERVER = "34.224.51.76:50051"

def main():
    print(f"Connecting to {SERVER}...")

    # Your original client uses insecure gRPC by default.
    channel = grpc.insecure_channel(SERVER)

    try:
        # Test TCP/gRPC channel connectivity
        grpc.channel_ready_future(channel).result(timeout=10)

        print("[OK] gRPC channel connected!")

        # Create service stub
        stub = task_pb2_grpc.TasksServiceStub(channel)

        # Test an actual RPC
        print("Testing GetJob RPC...")

        response = stub.GetJob(
            task_pb2.Job(job_id="__healthcheck__"),
            timeout=10
        )

        print("[OK] Server responded!")
        print(response)

    except grpc.FutureTimeoutError:
        print("[ERROR] Cannot establish gRPC channel.")
        print("Check server, port, firewall and AWS security group.")

    except grpc.RpcError as e:
        print("[RPC ERROR]")
        print("Code:", e.code())
        print("Details:", e.details())

        if e.code() == grpc.StatusCode.NOT_FOUND:
            print("[OK] Server is alive, job does not exist.")

    finally:
        channel.close()


if __name__ == "__main__":
    main()
