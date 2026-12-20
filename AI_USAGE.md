# AI Usage

## Approach

I used AI the same way I would in my day to day work as a software engineer: to speed up development, discuss technical approaches, and reduce repetitive work.

My focus was on defining the architecture, making key technical decisions, and ensuring the implementation met the requirements. I approached this project, and my all my day to day engineering assignments in general, is to use AI to help me implement things piece by piece,rather than all at once. This allows me to test each component independently as I go, catch issues early, and maintain a clear understanding of how everything works as I build it.

## Design and Implementation

I established the overall design and used AI to discuss alternatives, debate trade-offs, and identify potential edge cases.

Once the design was established, I used AI to assist with implementation, particularly for repetitive tasks such as creating data models, configuration classes, supporting utilities, and unit tests. Before AI, a lot of time would be taken up on repetitve tasks, and unit testing would often take longer than the actual implementation, but AI helps speed this up exponentially. 

I worked through the implementation file by file, making technical decisions along the way and committing each component separately. AI also helped with debugging and resolving issues identified during integration testing.

## Testing and Validation

I explicitly defined the expected behavior and test scenarios, including happy paths, failure scenarios, edge cases, timer behavior, and incident recovery. AI helped translate these scenarios into automated unit tests.

I ran the unit tests locally and validated the complete pipeline through Docker Compose, the Dagster and Flink interfaces, and direct inspection of Kafka events.

All 107 unit tests passed, and the pipeline was successfully tested using the original vendor delays.

## Engineering Ownership

My goal was to use AI to spend less time on repetitive implementation work and more time on design, business logic, reliability, readability, and testing. In some cases, I would have AI generate the initial skeleton of a component and then fill in the implementation details myself based on my understanding of the requirements and existing code. This allowed me to use AI as a development tool while maintaining a clear understanding of the code and ownership of how the solution was implemented.

While AI helped accelerate development, I remained responsible for the technical decisions/design, implementation, validation, and final solution.
