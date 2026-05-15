import asyncio
from dataclasses import dataclass
from typing import Tuple, Any

import grpc
import numpy as np
from tritonclient.grpc.aio import InferenceServerClient, InferInput, InferRequestedOutput
from tritonclient.utils import InferenceServerException
from consumer.conf import logger, settings


@dataclass(frozen=True)
class TritonModelConfig:
    input_name: str
    output_name: str
    scale: int


MODEL_CONFIGS: dict[str, TritonModelConfig] = {
    # model_repository/image_scale_l_x2/config.pbtxt
    "image_scale_l_x2": TritonModelConfig(
        input_name="x",
        output_name="OUTPUT__0",
        scale=2,
    ),
    # model_repository/image_scale_l_x4/config.pbtxt
    "image_scale_l_x4": TritonModelConfig(
        input_name="input",
        output_name="output",
        scale=4,
    ),
}


def get_model_config(model_name: str) -> TritonModelConfig | None:
    return MODEL_CONFIGS.get(model_name)


def get_model_scale(model_name: str) -> int | None:
    model_config = get_model_config(model_name)
    if model_config is None:
        return None
    return model_config.scale


def get_input_name(model_name: str) -> tuple[str, str] | tuple[None, None]:
    model_config = get_model_config(model_name)
    if model_config is None:
        return None, None
    return model_config.input_name, model_config.output_name


class TritonService:
    def __init__(self):
        self.tritonClient = None
        self.connected = False
        self._lock = asyncio.Lock()
        self._infer_semaphore = asyncio.Semaphore(1)

    @staticmethod
    def _read_output(resp: Any, output_name: str) -> Any:
        output = resp.as_numpy(output_name)
        if output is None:
            logger.error(f"[Triton] Response does not contain expected output tensor: {output_name}")
        return output

    async def start(self):
        async with self._lock:
            if self.connected:
                return
            try:
                self.tritonClient = InferenceServerClient(url=settings.TRITON_SERVER_URL, verbose=False)
                self.connected = True
            except InferenceServerException as e:
                await self.stop()
                logger.warning(f"[Triton] Triton not connected: {e}")
                self.tritonClient = None

    async def stop(self):
        if self.tritonClient:
            await self.tritonClient.close()
            self.connected = False

    async def image_infer(
            self,
            batch: np.ndarray,
            *,
            model_name: str,
            model_version: str,
            request_id: str,
            cancel_event: asyncio.Event | None = None
    ) -> Tuple[bool, None] | Tuple[bool, Any]:
        if not self.connected or self.tritonClient is None:
            logger.error("[Triton] Client is not connected")
            return False, None
        async with self._infer_semaphore:
            try:
                model_config = get_model_config(model_name)
                if model_config is None:
                    logger.error(f"[Triton] Unsupported model_name: {model_name}")
                    return False, None

                infer_input = InferInput(
                    name=model_config.input_name,
                    shape=batch.shape,
                    datatype="FP32"
                )
                infer_input.set_data_from_numpy(batch)
                infer_output = InferRequestedOutput(name=model_config.output_name)

                if cancel_event is not None and cancel_event.is_set():
                    return True, None

                infer_task = asyncio.create_task(
                    self.tritonClient.infer(
                        model_name=model_name,
                        inputs=[infer_input],
                        outputs=[infer_output],
                        model_version=model_version,
                        request_id=request_id,
                    )
                )

                if cancel_event is None:
                    resp = await infer_task
                    output = self._read_output(resp, model_config.output_name)
                    return output is not None, output

                cancel_task = asyncio.create_task(cancel_event.wait())

                done, pending = await asyncio.wait(
                    {infer_task, cancel_task},
                    return_when=asyncio.FIRST_COMPLETED
                )

                if cancel_task in done:
                    infer_task.cancel()
                    try:
                        await infer_task
                    except asyncio.CancelledError:
                        pass
                    except grpc.aio.AioRpcError as e:
                        logger.warning(f"[Triton] infer cancelled (AioRpcError): {e}")
                    except Exception as e:
                        logger.warning(f"[Triton] infer cancelled (err): {e}")

                    return True, None

                if infer_task in done:
                    try:
                        resp = infer_task.result()
                        output = self._read_output(resp, model_config.output_name)
                        return output is not None, output
                    finally:
                        if not cancel_task.done():
                            cancel_task.cancel()
                        for t in pending:
                            t.cancel()

                for t in pending:
                    t.cancel()

                return False, None
                # response = self.tritonClient.infer(
                #     model_name=model_name,
                #     inputs=[infer_input],
                #     outputs=[infer_output],
                #     model_version=model_version,
                #     request_id=request_id
                # )
                # return True, response.as_numpy("OUTPUT__0")
            except InferenceServerException as e:
                logger.error(f"[Triton] InferenceServerException: {e}")
                return False, None
            except Exception as e:
                logger.exception(f"[Triton] Unexpected exception in image_infer: {e}")
                return False, None
