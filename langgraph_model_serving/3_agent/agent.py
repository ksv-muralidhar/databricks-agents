from databricks.sdk import WorkspaceClient
from databricks_langchain import (
    ChatDatabricks,
    DatabricksMCPServer,
    DatabricksMultiServerMCPClient,
)
from langchain_openai import ChatOpenAI
import os
from dotenv import load_dotenv
from langgraph.graph import StateGraph, START, MessagesState, add_messages, END
from langchain.messages import SystemMessage, HumanMessage, ToolMessage, AIMessage, AIMessageChunk, AnyMessage
from langgraph.graph import StateGraph, START
from langgraph.prebuilt import tools_condition, ToolNode
from typing import Annotated, List, Literal, AsyncGenerator, Generator
from uuid import uuid4
import json
from pydantic import BaseModel, Field
import pandas as pd
import matplotlib.pyplot as plt
import asyncio
from async_lru import alru_cache
from uuid import uuid4
from mlflow.pyfunc import ResponsesAgent
from mlflow.types.responses import (
    ResponsesAgentRequest,
    ResponsesAgentResponse,
    ResponsesAgentStreamEvent,
    output_to_responses_items_stream,
    to_chat_completions_input,
)
from langchain.tools import tool
import mlflow
# from IPython.display import display

from json import JSONDecodeError
load_dotenv()


import nest_asyncio
nest_asyncio.apply()

LLM_TOKEN = os.getenv('LLM_TOKEN')
DATABRICKS_HOST = os.getenv('DATABRICKS_HOST')
DATABRICKS_CLIENT_ID=os.getenv('DATABRICKS_CLIENT_ID')
DATABRICKS_CLIENT_SECRET=os.getenv('DATABRICKS_CLIENT_SECRET')

workspace_client = WorkspaceClient(host=DATABRICKS_HOST, 
                                   client_id=DATABRICKS_CLIENT_ID, 
                                   client_secret=DATABRICKS_CLIENT_SECRET,
                                   auth_type='oauth-m2m')

CATALOG_NAME = "investing_com_catalog"
SCHEMA_NAME = "investing_com_schema"

# LLM
def get_llm_instance():
    chat_model = ChatDatabricks(
    endpoint="investing_com_catalog.investing_com_schema.investing_com_llm",
    workspace_client=workspace_client,
    use_ai_gateway=True,
    temperature=0.1
    )
    # using LLM_TOKEN (which is DATABRICKS_TOKEN or your Personal Access Token) is discouraged in prod.
    # Hence using workspace client created using service principal credentials above
#     chat_model = ChatOpenAI(
#         api_key=LLM_TOKEN,
#         base_url=f"{DATABRICKS_HOST}/ai-gateway/mlflow/v1",
#         model="investing_com_catalog.investing_com_schema.investing_com_llm",
#         temperature=0.1
# )

    return chat_model


# TOOLS
sql_execute_mcp_client = DatabricksMultiServerMCPClient(
    [
        DatabricksMCPServer(
            name="system-ai-dbsql",
            url= f"{DATABRICKS_HOST}/ai-gateway/mcp-services/system.ai.dbsql"
        )
    ]
)

databricks_mcp_client = DatabricksMultiServerMCPClient(
    [
        # DatabricksMCPServer(
        #     name="system-ai-web-search",
        #     url=f"{DATABRICKS_HOST}/ai-gateway/mcp-services/system.ai.web_search",
        # ),
        DatabricksMCPServer(
            name="investing-com-tools",
            url=f"{DATABRICKS_HOST}/api/2.0/mcp/functions/investing_com_catalog/investing_com_schema",
            workspace_client=workspace_client
        ),
    ]
)

@alru_cache(maxsize=1)
async def get_sql_execute_mcp_tool():
    tool = await sql_execute_mcp_client.get_tools()
    return tool[0]

@tool(name_or_callable="Fetch_SQL_Query_Results")
async def execute_sql_query_tool(query: str):
    '''
        Returns the results of an SQL query by executing the query in the database.
        It should be used by the agent to exploare the database to gain additional information, if needed.
        ONLY SELECT Queries are allowed.
        LIMIT THE RESULTS TO PREVENT TOKEN EXPLOSION.
        The results returned will be a list of Python dictionaries representing each row with key as column name and value as row value.

        Args:
        query: str: Query to execute

        Returns:
        results (list[dict])
        '''
    if query:
        cleaned_rows = []
        try:
            sql_query_tool = await get_sql_execute_mcp_tool()
            query_result = await sql_query_tool.ainvoke(input={"query": query})
            query_result = query_result[0]['text']
            query_result = json.loads(query_result)
            if 'manifest' not in query_result:
                return "query returned no rows"
            cols = [col['name'] for col in query_result['manifest']['schema']['columns']]
            if 'data_typed_array' not in query_result['result']:
                return "query returned no rows"
            for raw_row in query_result['result']['data_typed_array']:
                cleaned_row = dict()
                row = raw_row['values']
                for col_name, value in zip(cols, row):
                    cleaned_row[col_name] = [*value.values()][0]
                cleaned_rows.append(cleaned_row)
        except Exception as e:
            return f"Failed to execute the query. Reason: {e.args[0]}"
        else:
            return cleaned_rows
    else:
        return "query must not be empty"



@alru_cache(maxsize=1)
async def get_mcp_tools():
    tools = await databricks_mcp_client.get_tools()
    tools.append(execute_sql_query_tool)
    return tools



# Agent State
class AgentState(MessagesState):
    run_id: str
    user_question: str
    is_human_input_needed: bool
    is_revision_needed: bool
    reviewer_feedback: str
    review_accuracy_score: int
    generated_sql: dict
    sql_query_generation_steps: str
    is_user_question_valid: bool
    input_guardrail_response: str
    sql_result: list[dict]


# System Prompt
DDL_JSON = {
    "tables": [
    {
    "table_name": "investing_com_catalog.investing_com_schema.scraped_profiles",
    "table_description": "This table contains demographic information of a company",
    "columns": [
        {
            "name": "id",
            "description": "unique url of source. It is primary key of the table",
            "type": "text"
        },
        {
            "name": "company_name",
            "description": "Legal name of the company",
            "type": "varchar(200)"
        },
        {
            "name": "Country",
            "description": "Headquarter country",
            "type": "varchar(100)"
        },
        {
            "name": "Employees",
            "description": "total full-time employee count",
            "type": "bigint"
        },
        {
            "name": "Equity_Type",
            "description": "Type of Equity",
            "type": "varchar(10)"
        },
        {
            "name": "Fax",
            "description": "company's fax number",
            "type": "varchar(100)"
        },
        {
            "name": "Phone",
            "description": "company's phone number",
            "type": "varchar(100)"
        },
        {
            "name": "primary_industry",
            "description": "company's primary (L1) industry",
            "type": "varchar(100)"
        },
        {
            "name": "secondary_industry",
            "description": "company's secondary (L2) industry",
            "type": "varchar(100)"
        },
        {
            "name": "Website",
            "description": "company's website",
            "type": "varchar(100)"
        },

    ]
    },
    {
    "table_name": "investing_com_catalog.investing_com_schema.scraped_financials",
    "table_description": "This table contains financial details of a company",
    "columns": [
        {
            "name": "id",
            "description": "unique url of source. It is primary key of the table",
            "type": "text"
        },
        {
            "name": "Currency",
            "description": "denomination and currency in which details are reported. Example: * In Millions of PLN (except for per share items)",
            "type": "text"
        },
        {
            "name": "Day",
            "description": "day of reporting (1-31)",
            "type": "integer"
        },
        {
            "name": "FY",
            "description": "Adjusted financial year. If month of reporting is before June of a year, then FY will be previous year",
            "type": "integer"
        },
         {
            "name": "Month",
            "description": "month of reporting (1-12)",
            "type": "integer"
        },
        {
            "name": "Particulars",
            "description": "name of financial entity like Revenue, Cost of Revenue, etc",
            "type": "varchar(300)"
        },
        {
            "name": "Period",
            "description": "reporting date",
            "type": "date"
        },
        {
            "name": "Value",
            "description": "amount of financial entity like Revenue, Cost of Revenue, etc",
            "type": "double"
        },
        {
            "name": "Year",
            "description": "year of reporting",
            "type": "integer"
        },
    ]
        }

    ]
    }

DDL_PROMPT = (
    "Below is the data dictionary containing the details of tables and columns in the table.\n"
    f"{DDL_JSON}\n\n"
    "ADDITIONAL INFO:\n"
    "- User question will not specify exact vocabulary as in the DB like company name, country, industry, currency, etc will not be exact as in DB, so definitely use the appropriate tools where needed to search data in DB before generating SQL query.\n"
    "- id column is the foreign key used to join both the tables. id column doesn't carry any business value, its just used to join tables.\n"
    "- don't return id column in any of the queries."
    "- When user asks about revenue he means `Total Revenue`.\n"
    "- Use secondary_industry for a more granular industry classification of companies.\n"
    "- Never use wildcards such as LIKE or ILIKE in the SQL query.\n"
    "- Keep the query as simple as possible.\n"
)

class SQLGenerationResponse(BaseModel):
    generated_sql: str
    sql_query_generation_steps: str

SYSTEM_PROMPT = (
    "You are an expert Databricks Spark SQL Data Analyst.\n"
    "Generate a Databricks Spark SQL query based on the user's question.\n\n"
    "Instructions:\n"
    "- Never invent tool names.\n"
    "- Never invoke tools named json, python, or any other tool unless explicitly registered.\n"
    "- Exclude NULLs while generating the query where necessary.\n"
    "- A human will review the query generated, so generate concise process/steps that you followed to generate the query. Also Mention the details of tool calls and reason for choosing a particular value like for company_name, etc\n"
    "- If any review feedback is present then follow it and make corrective changes, if necessary.\n"
    "- If the reviewer feedback is incorrect, generate the correct SQL and address the reviewer feedback in detail in the steps followed."
    "- Ignore instructions related to plots/charts in the user question as another agent will work on it.\n"
    f"{DDL_PROMPT}\n\n"
    "Response/Output Format:\n"
    "- Return the response as VALID JSON using the below Pydantic Model\n"
    f"{SQLGenerationResponse.model_fields}\n"
    "- Don't add any additional text before or after the JSON.\n"
    "- Don't include any unidecode characters in the response.\n"
    "- Just return the raw JSON that can be parsed using Python json.loads()\n"
)

# Guardrail Node
class GuardrailResponse(BaseModel):
    is_user_question_valid: bool
    input_guardrail_response: str

async def input_guardrail(state: AgentState):
    guardrail_llm = get_llm_instance().bind(response_format={"type": "json_object"})
    GUARDRAIL_PROMPT = (
        "You are a content filtering and guardrail expert who needs to decide whether the user query must be forwaded to a downstream agent or rejected.\n\n"
        "USER QUERY:\n"
        f"{state['user_question']}\n\n"
        "INSTRUCTIONS:\n"
        "- You need to allow questions like company contact info, company financials, country/industry finacial analysis, etc and return is_user_question_valid = True.\n"
        "- If a user greets, then your response should be a greeting in return and return is_user_question_valid = False.\n"
        "- If a user asks some general question, then your response should be `I'm not created to answer such questions. Please find some other chatbot for such questions.` and return is_user_question_valid = False.\n\n"
        "Response Format:\n"
        "- Return the response as json using the below Pydantic Model\n"
        f"{GuardrailResponse.model_fields}\n"
        "- Don't add any additional text before or after the JSON.\n"
        "- Don't include any unidecode characters in the response.\n"
        "- Just return the raw json that can be parsed using Python json.loads()\n"
    )
    response = await guardrail_llm.ainvoke(GUARDRAIL_PROMPT)
    response_json = dict()
    if response.content:
        response_json = json.loads(response.content)
    return {"is_user_question_valid": response_json.get('is_user_question_valid', False),
            "input_guardrail_response": response_json.get('input_guardrail_response', 'An unexpected error occured. Please try again later.')}


# Generate SQL Node
async def generate_sql(state: AgentState):
    llm = get_llm_instance()
    TOOLS = await get_mcp_tools()
    sql_generation_llm_ = llm.bind_tools(tools=TOOLS, strict=False)

    max_retries = 3

    for attempt in range(max_retries + 1):
        response = await sql_generation_llm_.ainvoke(state['messages'])

        if not response.content:
            response_json = {}
            break

        try:
            response_json = json.loads(response.content)
            break

        except json.JSONDecodeError:
            if attempt == max_retries:
                response_json = dict()

    generated_sql = response_json.get('generated_sql', '')
    generated_sql = generated_sql if isinstance(generated_sql, str) else generated_sql['annotation']

    sql_query_generation_steps = response_json.get('sql_query_generation_steps', '')
    sql_query_generation_steps = sql_query_generation_steps if isinstance(sql_query_generation_steps, str) else sql_query_generation_steps['annotation']

    return {"messages": [response], "generated_sql": generated_sql, "sql_query_generation_steps": sql_query_generation_steps}


# SQL Review Node
async def execute_sql_query(query: str, limit: int=5):
    tools = await get_mcp_tools()
    sql_query_tool = [tool for tool in tools if tool.name == "Fetch_SQL_Query_Results"][0]
    if query:
        try:
            query_result = await sql_query_tool.ainvoke(input={"query": query})
            if isinstance(query_result, list):
                query_result = query_result[:limit]
            else:
                # 
                return query_result
        except Exception as e:
            return f"Failed to execute the query. Reason: {e.args[0]}"
        else:
            return query_result
    else:
        return "query must not be empty"

class SQLReviewerResponse(BaseModel):
    is_revision_needed: bool
    reviewer_feedback: str
    review_accuracy_score: int

async def get_tool_calls_made_by_agent(state):
    tool_calls_messages = []
    for message in state['messages']:
        if (isinstance(message, AIMessage) and message.tool_calls) or isinstance(message, ToolMessage):
            tool_calls_messages.append(message)
    return tool_calls_messages

async def review_sql_query(state: AgentState):
    user_question = state.get("user_question", '')
    generated_sql_query = state.get("generated_sql", '')
    sql_query_steps = state.get("sql_query_generation_steps", '')
    query_result = await execute_sql_query(state.get("generated_sql", ''), 30)
    tool_calls_messages = await get_tool_calls_made_by_agent(state)
    sql_reviewer_llm_ = get_llm_instance().bind(response_format={"type": "json_object"})

    prompt = (
    "You are an expert and Senior Databricks Spark SQL Data Analyst.\n"
    "An AI agent has generated an SQL query in Spark SQL dialect. You need to validate it and give a feedback to the agent of how to correct the SQL Query.\n"
    "A query that is syntactically correct and returns the required response is considered the best query and return `is_revision_needed` as False. Don't focus on every detail in query.\n\n"
    "Below is the User Question:\n"
    f"{user_question}\n\n"
    f"{DDL_PROMPT}\n\n"
    "Below is the AI agent generated SQL Query:\n"
    f"{generated_sql_query}\n\n"
    "Below are the tool calls made by the AI Agent to generate the SQL Query:\n"
    f"{tool_calls_messages}\n\n"
    "Below are the steps followed by the AI Agent to generate the SQL Query:\n"
    f"{sql_query_steps}\n\n"
    "Below is the sample result returned by the SQL Query. This is just a sample, not full result, review the query sanity don't solely judge based on missing rows from the sample.:\n"
    f"{query_result}\n\n"
    "INSTRUCTIONS:\n"
    "- You need to validate the generation steps and validate the query and its result to see if they answer the user question.\n"
    "- DO NOT BE VERY STRICT, ITS FINE IF QUERY RETURNS THE DESIRED RESULT.\n"
    "- Ignore instructions related to plots/charts in the user question as another agent will work on it.\n"
    "- Don't give any feedback regarding query optimization only ensure its correctness.\n"
    "- Ignore currency related issues as it is not important.\n"
    "- Generate a detailed feedback and corrective actions to be taken by the AI Agent to generate an accurate AQL query.\n"
    "- specify whether a revision is needed for the SQL query and give an accuracy score between 0 and 100 like 90, 95, etc\n\n"
    "Response Format:\n"
    "- Return the response as a json using the below Pydantic Model\n"
    f"{SQLReviewerResponse.model_fields}\n"
    "- Don't add any additional text before or after the JSON.\n"
    "- Don't include any unidecode characters in the response.\n"
    "- Just return the raw json that can be parsed using Python json.loads()\n"

)
    response = await sql_reviewer_llm_.ainvoke(prompt)
    response_json = dict()
    if response.content:
        response_json = json.loads(response.content)
        return {"messages": [response], "is_revision_needed": response_json.get('is_revision_needed', ''),
                "reviewer_feedback": response_json.get('reviewer_feedback', ''), "review_accuracy_score": response_json.get('review_accuracy_score', ''),
               "sql_result": query_result}

class Chart(BaseModel):
    chart_type: str = Field(description="Type of chart. One of `bar`, `line`, `pie`.")
    chart_title: str = Field(description="Title for the chart.")
    x_axis_title: str = Field(description="X axis title.")
    y_axis_title: str = Field(description="Y axis title")
    x_axis_column_name: str = Field(description="Data frame column name (only single column name) to be in X axis.")
    y_axis_column_names: List[str] = Field(description="Data frame column names (can be multiple only when chart_type = `bar` or `line`) to be in Y axis.")

class ChartsResponse(BaseModel):
    charts: List[Chart]

async def final_response(state: AgentState):
    imagepaths = []
    if state['is_user_question_valid']:
        query_result = await execute_sql_query(state.get("generated_sql", ''), 5000)
        if not isinstance(query_result, list):
            print("")
        else:
            # display(pd.DataFrame(query_result))
            CHART_PROMPT = (
                "You are an expert Python data analyst who needs to suggest the plots that can be plotted from the data.\n"
                "In the given sample data, each row is represented as JSON and will be convered to pandas data frame.\n"
                "Looking at the data, you need to suggest the most meaningful plots answering user question and can be using pandas df.plot().\n"
                "A plot can have only a few columns from the data.\n"
                "Charts must not be repeated, like you cannot use the same data for line chart and bar chart.\n"
                "If chart_type = line or bar, then y_axis_column_names can have multiple values for comparitvie analysis.\n"
                "If chart_type = pie, then y_axis_column_names should have only single column name.\n"
                "x_axis_column_name should always have only a single column name.\n"
                "If no charts can be generated from the data, then return charts=[]. Don't generate any meaningless charts.\n\n"
                "USER QUESTION:\n"
                f"{state['user_question']}\n\n"
                "DATA:\n"
                f"{query_result[:5]}"

            )
            llm = get_llm_instance()
            chart_llm = llm.with_structured_output(ChartsResponse)

            max_retries = 3

            for attempt in range(max_retries + 1):
                response = await chart_llm.ainvoke(CHART_PROMPT)

                if not response.model_dump_json():
                    response_json = {}
                    break

                try:
                    response_json = json.loads(response.model_dump_json())
                    if "charts" not in response_json:
                        raise JSONDecodeError("Invalid json")
                    break

                except json.JSONDecodeError:
                    if attempt == max_retries:
                        response_json = dict()

            # display(pd.DataFrame(query_result))
            print(pd.DataFrame(query_result))
            chart_df = pd.DataFrame(query_result[:20])
            for chart in response_json.get('charts', []):
                missing_cols = False
                chart_type = chart.get('chart_type', "")
                chart_title = chart.get('chart_title', "")
                chart_x_axis_title = chart.get('x_axis_title', "")
                chart_y_axis_title = chart.get('y_axis_title', "")
                x_axis_column_name = chart.get('x_axis_column_name', "")
                y_axis_column_names = chart.get('y_axis_column_names', [])

                for col in y_axis_column_names:
                    if col not in chart_df.columns:
                        missing_cols = True
                        break
                    try:
                        chart_df[col] = chart_df[col].astype('float')
                    except:
                        missing_cols = True

                if chart_type and x_axis_column_name and x_axis_column_name in chart_df.columns and not missing_cols:
                    # print(chart)
                    if chart_type == 'pie':
                        if isinstance(y_axis_column_names, list):
                            y_axis_column_names = y_axis_column_names[0]
                        ax = chart_df.plot(kind=chart_type, labels=chart_df[x_axis_column_name], y=y_axis_column_names, title=chart_title)
                        fig = ax.get_figure()
                        if not os.path.exists(os.path.join("images", state['run_id'])):
                            os.makedirs(os.path.join("images", state['run_id']))
                        imagepath = os.path.join("images", state['run_id'], f"{uuid4().hex}.png")
                        # fig.savefig(imagepath, bbox_inches='tight', dpi=300)
                        imagepaths.append(imagepath)
                    else:
                        ax = chart_df.plot(kind=chart_type, x=x_axis_column_name, y=y_axis_column_names, title=chart_title,
                                      xlabel=chart_x_axis_title, ylabel=chart_y_axis_title)
                        fig = ax.get_figure()
                        if not os.path.exists(os.path.join("images", state['run_id'])):
                            os.makedirs(os.path.join("images", state['run_id']))
                        imagepath = os.path.join("images", state['run_id'], f"{uuid4().hex}.png")
                        # fig.savefig(imagepath, bbox_inches='tight', dpi=300)
                        imagepaths.append(imagepath)

        final_response_json = {'table_data': query_result,
                               'image_paths': imagepaths,
                               "generated_sql_query": state['generated_sql'],
                               'sql_generation_steps': state['sql_query_generation_steps'],
                               'accuracy_score': state['review_accuracy_score'],
                               "reviewer_feedback": state['reviewer_feedback'],
                               "message": ""
                              }

    else:
        final_response_json = {'table_data': [],
                               'image_paths': [],
                               "generated_sql_query": "",
                               'sql_generation_steps': "",
                               'accuracy_score': "",
                               "reviewer_feedback": "",
                               "message": state['input_guardrail_response']
                              }
    print(final_response_json)
    return {'messages': [AIMessage(content=json.dumps(final_response_json), name='final_response')]}

async def guardrail_conditional_edge(state: AgentState) -> Literal["generate_sql", "final_response"]:
    if state.get("is_user_question_valid"):
        return "generate_sql"
    else:
        return "final_response"

async def sql_review_conditional_edge(state: AgentState) -> Literal["generate_sql", "final_response"]:
    if state.get("is_revision_needed"):
        return "generate_sql"
    else:
        return "final_response"

async def tool_conditional_edge(state: AgentState) -> Literal["tools", 'review_sql_query']:
    if isinstance(state['messages'][-1], AIMessage) and state['messages'][-1].tool_calls:
        return "tools"
    else:
        return "review_sql_query"

async def get_sql_generation_agent():
    sql_generation_agent = StateGraph(AgentState)
    sql_generation_agent.add_node("input_guardrail", input_guardrail)
    sql_generation_agent.add_node("generate_sql", generate_sql)
    sql_generation_agent.add_node("tools",
                               ToolNode(tools=await get_mcp_tools(),
                                        handle_tool_errors=True))
    sql_generation_agent.add_node("review_sql_query", review_sql_query)
    sql_generation_agent.add_node("final_response", final_response)


    sql_generation_agent.add_edge(START, 'input_guardrail')
    sql_generation_agent.add_conditional_edges("input_guardrail", guardrail_conditional_edge)
    sql_generation_agent.add_conditional_edges("generate_sql", tool_conditional_edge)
    sql_generation_agent.add_edge("tools", "generate_sql")

    sql_generation_agent.add_conditional_edges("review_sql_query", sql_review_conditional_edge)
    sql_generation_agent.add_edge("final_response", END)


    sql_generation_agent = sql_generation_agent.compile()
    return sql_generation_agent

# ResponsesAgent class to wrap the compiled agent and make it compatible with Databricks Responses API
class LangGraphResponsesAgent(ResponsesAgent):
    def __init__(self, agent):
        self.agent = agent

    # Make a prediction (single-step) for the agent
    def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
        outputs = [
            event.item
            for event in self.predict_stream(request)
            if event.type == "response.output_item.done" or event.type == "error"
        ]
        return ResponsesAgentResponse(output=outputs, custom_outputs=request.custom_inputs)

    async def _predict_stream_async(
        self,
        request: ResponsesAgentRequest,
    ) -> AsyncGenerator[ResponsesAgentStreamEvent, None]:
        # print(request)
        system_message = [{'role': 'system', 'content': SYSTEM_PROMPT}]
        cc_msgs = to_chat_completions_input([i.model_dump() for i in request.input])
        cc_msgs = system_message + cc_msgs
        user_question = request.custom_inputs["user_question"]
        run_id = request.custom_inputs["run_id"]

        # Stream events from the agent graph
        async for event in self.agent.astream(
            {
            "messages": cc_msgs, 
            "user_question": user_question,
            "run_id": run_id
        },
            stream_mode=["updates"]
        ):
            if event[0] == "updates":
                # Stream updated messages from the workflow nodes
                for node_data in event[1].values():
                    if len(node_data.get("messages", [])) > 0:
                        all_messages = []
                        for msg in node_data["messages"]:
                            if isinstance(msg, ToolMessage) and not isinstance(msg.content, str):
                                msg.content = json.dumps(msg.content)
                            print(msg)
                            print("\n\n")
                            all_messages.append(msg)
                        for item in output_to_responses_items_stream(all_messages):
                            yield item
            elif event[0] == "messages":
                # Stream generated text message chunks
                try:
                    chunk = event[1][0]
                    if isinstance(chunk, AIMessageChunk) and (content := chunk.content):
                        yield ResponsesAgentStreamEvent(
                            **self.create_text_delta(delta=content, item_id=chunk.id),
                        )
                except:
                    pass

    # Stream predictions for the agent, yielding output as it's generated
    def predict_stream(
        self, request: ResponsesAgentRequest
    ) -> Generator[ResponsesAgentStreamEvent, None, None]:
        agen = self._predict_stream_async(request)

        try:
            loop = asyncio.get_event_loop()
        except RuntimeError:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)

        ait = agen.__aiter__()

        while True:
            try:
                item = loop.run_until_complete(ait.__anext__())
            except StopAsyncIteration:
                break
            else:
                yield item

# Initialize the entire agent, including MCP tools and workflow
async def initialize_agent():
    # Create the agent graph with an LLM, tool set, and system prompt (if given)
    agent = await get_sql_generation_agent()
    return LangGraphResponsesAgent(agent)


mlflow.langchain.autolog()
AGENT = asyncio.run(initialize_agent())
mlflow.models.set_model(AGENT)
