output "api_base_url" {
  description = "HTTP API endpoint. Public and unauthenticated in v0.1."
  value       = aws_apigatewayv2_stage.dev.invoke_url
}

output "lambda_function_name" {
  value = aws_lambda_function.transaction_api.function_name
}
