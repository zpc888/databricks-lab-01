import mlflow
from mlflow.pyfunc import ResponsesAgent
from mlflow.types.responses import ResponsesAgentRequest, ResponsesAgentResponse
from databricks.sdk import WorkspaceClient
from pydantic import BaseModel, Field
from typing import Literal

# 1. DTO class defining the strict JSON schema we expect back from the LLM
class CommentAnalysis(BaseModel):
    attitude: Literal["Positive", "Negative", "Neutral", "Mixed"] = Field(
        description="The overall sentiment or attitude of the user comment."
    )
    topic: Literal["Billing", "Performance & Bugs", "UX & Feature Request", "Customer Support", "Other"] = Field(
        description="The primary subject or category of the comment."
    )
    confidence_reason: str = Field(
        description="A brief 1-sentence explanation of why this attitude and topic were chosen."
    )

# 2. The Agent class (analogous to a Java @Service class)
class CommentAnalyzerAgent(ResponsesAgent):
    def __init__(self):
        # Connects to Databricks Foundation Model APIs using workspace credentials
        self.client = WorkspaceClient().serving_endpoints.get_open_ai_client()

    def normalize_text(self, text: str) -> str:
        # Custom helper method to clean extra whitespace
        return " ".join(text.strip().split())

    def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
        # Grab the latest user comment from the incoming request list
        raw_comment = request.input[-1].content
        clean_comment = self.normalize_text(raw_comment)

        # Call Llama 3.3 70B and force it to populate our CommentAnalysis DTO
        response = self.client.beta.chat.completions.parse(
            model="databricks-meta-llama-3-3-70b-instruct",
            messages=[
                {
                    "role": "system",
                    "content": "You are a customer feedback analyst. Classify the attitude and topic of each user comment."
                },
                {"role": "user", "content": clean_comment}
            ],
            response_format=CommentAnalysis,
            temperature=0.0
        )

        # Extract the first choice and serialize the Pydantic DTO into a JSON string
        structured_json = response.choices[0].message.parsed.model_dump_json()
        output_item = self.create_text_output_item(structured_json, id="msg_0")
        return ResponsesAgentResponse(output=[output_item])

# 3. Tell MLflow which class instance to run when this file is deployed
mlflow.models.set_model(CommentAnalyzerAgent())
